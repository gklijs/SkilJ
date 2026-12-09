//! `BoundedContextSpec` -> real Rust source, via `quote!`. See this
//! crate's own root doc comment/`spec.rs` for what's in and out of
//! scope. Every generated item uses fully-qualified paths
//! (`::serde::Serialize`, not `Serialize`) deliberately - the emitted
//! code is spliced into a consumer's own module via `include!()`, and
//! shouldn't depend on that module happening to have the right `use`
//! statements in scope.

use crate::spec::{
    BlindTagSpec, BlobSpec, BoundedContextSpec, CommandTypeSpec, ErasureSpec, EventTypeSpec,
    FieldSpec, FieldType, QueryItemSpec, SensitiveSpec,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use std::collections::BTreeMap;

pub fn emit(spec: &BoundedContextSpec) -> TokenStream {
    let bc_name = &spec.bounded_context;
    let bc_const = quote! {
        pub const BOUNDED_CONTEXT: &str = #bc_name;
    };

    let event_enum_ident = format_ident!("{}", event_enum_name(bc_name));

    // Blind tag key -> its marker type: every tag on the key is blind.
    let blind: BlindKeys = spec
        .blind_tags
        .iter()
        .map(|b| (b.key.clone(), b.name.clone()))
        .collect();
    let blind_items = spec.blind_tags.iter().map(emit_blind_tag);
    let event_items = spec.event_types.iter().map(|e| emit_event_type(e, &blind));
    let command_items = spec
        .command_types
        .iter()
        .map(|c| emit_command_type(c, &event_enum_ident, &blind));
    let event_enum = emit_event_enum(spec, &event_enum_ident);
    let built_in_items = built_in_event_types(spec)
        .into_iter()
        .map(emit_built_in_event_type);

    quote! {
        #bc_const
        #(#blind_items)*
        #(#built_in_items)*
        #(#event_items)*
        #(#command_items)*
        #event_enum
    }
}

/// What a `.skilj.toml` can't declare an event type of its own under: the store
/// treats these names specially (docs/architecture.md §235, §236).
pub(crate) const BUILT_IN_EVENT_TYPES: [&str; 3] =
    ["EventRetracted", "EventDoubted", "DoubtLifted"];

/// The built-in event types this spec registers.
pub(crate) fn built_in_event_types(spec: &BoundedContextSpec) -> Vec<&'static str> {
    let mut names = Vec::new();
    if spec.retractions {
        names.push("EventRetracted");
    }
    if spec.doubts {
        names.extend(["EventDoubted", "DoubtLifted"]);
    }
    names
}

/// A marker registering a built-in event type under `#[auto_register]`, with the
/// payload the store's check of the reserved name expects.
fn emit_built_in_event_type(name: &str) -> TokenStream {
    let marker = format_ident!("{}", name);
    let payload = if name == "EventRetracted" {
        quote! { ::skilj_core::retraction::RetractionPayload }
    } else {
        quote! { ::skilj_core::retraction::DoubtPayload }
    };
    quote! {
        pub struct #marker;

        #[::skilj::auto_register(BOUNDED_CONTEXT)]
        impl ::skilj::EventType for #marker {
            type Payload = #payload;
            const NAME: &'static str = #name;
            fn event_read_allowed() -> bool { true }
        }
    }
}

fn field_type_tokens(ty: FieldType) -> TokenStream {
    match ty {
        FieldType::String => quote! { String },
        FieldType::I64 => quote! { i64 },
        FieldType::Bool => quote! { bool },
        FieldType::Blob => quote! { ::skilj_core::blob::BlobRef },
    }
}

/// The payload struct shared by both an event type and a command type -
/// `#[derive(...)]` list matches every hand-written payload struct in
/// `skilj-demo` exactly (`Debug, Clone, Serialize, Deserialize,
/// JsonSchema`), since that's the real bound the plugin API's own
/// `type Payload: Serialize + DeserializeOwned + JsonSchema` requires
/// (`Clone`/`Debug` aren't required by the trait itself, but every real
/// payload struct in this codebase has them, and `EventSpec`/
/// `CommandDecision` construction wants `Clone` in practice).
fn payload_struct(type_name: &str, fields: &[FieldSpec]) -> (syn::Ident, TokenStream) {
    let struct_ident = format_ident!("{type_name}Payload");
    let field_tokens = fields.iter().map(|f| {
        let field_ident = field_ident(&f.name);
        let ty = field_type_tokens(f.ty);
        quote! { pub #field_ident: #ty }
    });
    let tokens = quote! {
        #[derive(Debug, Clone, ::serde::Serialize, ::serde::Deserialize, ::schemars::JsonSchema)]
        pub struct #struct_ident {
            #(#field_tokens),*
        }
    };
    (struct_ident, tokens)
}

/// Blind tag key -> the `BlindTag` marker type declaring it.
type BlindKeys = BTreeMap<String, String>;

/// One tag mapping: `TagMapping::blind::<Marker>` for a key a
/// `[[blind_tag]]` declares, `TagMapping::new` otherwise.
fn tag_mapping(key: &str, field: &str, blind: &BlindKeys) -> TokenStream {
    match blind.get(key) {
        Some(marker) => {
            let marker = format_ident!("{}", marker);
            quote! { ::skilj_core::shared::TagMapping::blind::<#marker>(#field) }
        }
        None => quote! { ::skilj_core::shared::TagMapping::new(#key, #field) },
    }
}

/// `None` when `tags` is empty - the trait's own default
/// (`Vec::new()`) already covers that case, so nothing needs
/// overriding; emitting an override anyway would just be a longer way
/// to say the same thing.
fn tag_mappings_fn(tags: &BTreeMap<String, String>, blind: &BlindKeys) -> Option<TokenStream> {
    if tags.is_empty() {
        return None;
    }
    let entries = tags
        .iter()
        .map(|(key, field)| tag_mapping(key, field, blind));
    // `Vec::from([...])`, not `vec![...]`: prettyplease leaves a macro's
    // tokens unformatted (`blind:: < Marker >`), and this is read in
    // review (§191).
    Some(quote! {
        fn tag_mappings() -> Vec<::skilj_core::shared::TagMapping> {
            Vec::from([#(#entries),*])
        }
    })
}

/// `None` when `query` is empty - the trait's own default (no query)
/// covers that, as `tag_mappings_fn` does for no tags. Each item's tags
/// are looked up in the command type's own `tags`; `spec::validate` has
/// already refused one that isn't there. `reads_nothing` is the lone
/// `QueryItemMapping::nothing()` (docs/architecture.md §201); `spec::validate`
/// has refused it together with items.
fn consistency_query_fn(
    query: &[QueryItemSpec],
    reads_nothing: bool,
    retractable: bool,
    tags: &BTreeMap<String, String>,
    blind: &BlindKeys,
) -> Option<TokenStream> {
    if reads_nothing {
        return Some(quote! {
            fn consistency_query() -> Vec<::skilj_core::shared::QueryItemMapping> {
                Vec::from([::skilj_core::shared::QueryItemMapping::nothing()])
            }
        });
    }
    if query.is_empty() {
        return None;
    }
    let items = query.iter().map(|item| {
        // A retraction carries the tags of what it retracts, and a decision
        // folding around them needs each: docs/architecture.md §235.
        let mut event_types = item.event_types.clone();
        if retractable
            && !event_types.is_empty()
            && !event_types.iter().any(|name| name == "EventRetracted")
        {
            event_types.push("EventRetracted".to_string());
        }
        let tag_mappings = item
            .tags
            .iter()
            .map(|key| tag_mapping(key, &tags[key], blind));
        let latest = match item.latest {
            Some(count) => quote! { Some(#count) },
            None => quote! { None },
        };
        quote! {
            ::skilj_core::shared::QueryItemMapping {
                event_types: Vec::from([#(#event_types.to_string()),*]),
                tag_mappings: Vec::from([#(#tag_mappings),*]),
                latest: #latest,
                snapshot: None,
            }
        }
    });
    // `Vec::from([...])`, not `vec![...]`: prettyplease leaves a macro's
    // tokens unformatted, and this is read in review (§191).
    Some(quote! {
        fn consistency_query() -> Vec<::skilj_core::shared::QueryItemMapping> {
            Vec::from([#(#items),*])
        }
    })
}

/// `None` when there are none - the trait's own default.
fn sensitive_fields_fn(sensitive: &[SensitiveSpec]) -> Option<TokenStream> {
    if sensitive.is_empty() {
        return None;
    }
    let entries = sensitive.iter().map(|s| {
        let (field, subject_key, subject_field) = (&s.field, &s.subject_key, &s.subject_field);
        quote! { ::skilj_core::shared::SensitiveField::new(#field, #subject_key, #subject_field) }
    });
    Some(quote! {
        fn sensitive_fields() -> Vec<::skilj_core::shared::SensitiveField> {
            Vec::from([#(#entries),*])
        }
    })
}

/// `None` when no field is `blob`-typed - the trait's own default.
fn blob_fields_fn(fields: &[FieldSpec], blobs: &[BlobSpec]) -> Option<TokenStream> {
    let entries: Vec<TokenStream> = fields
        .iter()
        .filter(|f| f.ty == FieldType::Blob)
        .map(|f| {
            let field = &f.name;
            match blobs.iter().find(|b| b.field == f.name) {
                Some(blob) => {
                    let (subject_key, subject_field) = (&blob.subject_key, &blob.subject_field);
                    quote! { ::skilj_core::blob::BlobField::with_subject(#field, #subject_key, #subject_field) }
                }
                None => quote! { ::skilj_core::blob::BlobField::new(#field) },
            }
        })
        .collect();
    if entries.is_empty() {
        return None;
    }
    Some(quote! {
        fn blob_fields() -> Vec<::skilj_core::blob::BlobField> {
            Vec::from([#(#entries),*])
        }
    })
}

/// A `[[blind_tag]]`: its marker type and `BlindTag` impl
/// (docs/architecture.md §205). `spec::validate` has refused a
/// `with_subject` erasure without a subject and a normalizer that is
/// neither a ready-made one nor a path.
fn emit_blind_tag(blind: &BlindTagSpec) -> TokenStream {
    let marker_ident = format_ident!("{}", blind.name);
    let key = &blind.key;
    let version = proc_macro2::Literal::u32_unsuffixed(blind.normalizer_version);
    let erasure = match (blind.erasure, &blind.subject, &blind.subject_tag) {
        (ErasureSpec::WithSubject, Some(subject), Some(subject_tag)) if subject_tag != subject => {
            quote! {
                ::skilj::BlindErasure::WithSubject {
                    subject_key: #subject,
                    subject_tag: #subject_tag,
                }
            }
        }
        (ErasureSpec::WithSubject, Some(subject), _) => {
            quote! { ::skilj::BlindErasure::with_subject(#subject) }
        }
        _ => quote! { ::skilj::BlindErasure::Keep },
    };
    let normalize_fn = blind.normalize.as_deref().map(|normalize| {
        let function: syn::Path = if crate::spec::NORMALIZERS.contains(&normalize) {
            let name = format_ident!("{}", normalize);
            syn::parse_quote! { ::skilj::normalize::#name }
        } else {
            syn::parse_str(normalize).expect("spec::validate refused an unparseable path")
        };
        quote! {
            fn normalize(value: &str) -> String {
                #function(value)
            }
        }
    });
    quote! {
        pub struct #marker_ident;

        #[::skilj::auto_register(BOUNDED_CONTEXT)]
        impl ::skilj::BlindTag for #marker_ident {
            const TAG_KEY: &'static str = #key;
            const NORMALIZER_VERSION: u32 = #version;
            const ERASURE: ::skilj::BlindErasure = #erasure;
            #normalize_fn
        }
    }
}

fn emit_event_type(event: &EventTypeSpec, blind: &BlindKeys) -> TokenStream {
    let (payload_ident, payload_tokens) = payload_struct(&event.name, &event.fields);
    let marker_ident = format_ident!("{}", event.name);
    let name_lit = &event.name;
    let tag_fn = tag_mappings_fn(&event.tags, blind);
    let sensitive_fn = sensitive_fields_fn(&event.sensitive);
    let blob_fn = blob_fields_fn(&event.fields, &event.blobs);

    quote! {
        #payload_tokens

        pub struct #marker_ident;

        #[::skilj::auto_register(BOUNDED_CONTEXT)]
        impl ::skilj::EventType for #marker_ident {
            type Payload = #payload_ident;
            const NAME: &'static str = #name_lit;
            #tag_fn
            #sensitive_fn
            #blob_fn
        }
    }
}

/// `decide()` is generated as a one-line delegation to a hand-written
/// free function, `decide_<snake_case(NAME)>` - the including module is
/// expected to already define it (the same `.skilj.toml`-adjacent Rust
/// file this codegen's own output is spliced into via `include!`, per
/// `skilj-demo/build.rs`'s own doc comment). A missing one is a real,
/// immediate "cannot find function" compile error in the including
/// crate - never a silent gap, and never something this crate itself
/// needs to detect ahead of time.
fn emit_command_type(
    command: &CommandTypeSpec,
    event_enum_ident: &syn::Ident,
    blind: &BlindKeys,
) -> TokenStream {
    let (payload_ident, payload_tokens) = payload_struct(&command.name, &command.fields);
    let marker_ident = format_ident!("{}", command.name);
    let name_lit = &command.name;
    let tag_fn = tag_mappings_fn(&command.tags, blind);
    let sensitive_fn = sensitive_fields_fn(&command.sensitive);
    let blob_fn = blob_fields_fn(&command.fields, &command.blobs);
    let query_fn = consistency_query_fn(
        &command.query,
        command.reads_nothing,
        command.retractable,
        &command.tags,
        blind,
    );
    let event_type = if command.retractable {
        quote! { ::skilj_core::retraction::Retractable<#event_enum_ident> }
    } else {
        quote! { #event_enum_ident }
    };
    let rest_fn = command.rest_trigger_allowed.then(|| {
        quote! {
            fn rest_trigger_allowed() -> bool { true }
        }
    });
    // docs/architecture.md §263: emitted only when set, so the generated
    // code of a file without them is unchanged.
    let agent_fn = command.agent_callable.then(|| {
        quote! {
            fn agent_callable() -> bool { true }
        }
    });
    let description_fn = command.description.as_ref().map(|description| {
        quote! {
            fn description() -> Option<&'static str> { Some(#description) }
        }
    });
    let kinds_fn = (!command.rejection_kinds.is_empty()).then(|| {
        let kinds = &command.rejection_kinds;
        quote! {
            fn rejection_kinds() -> &'static [&'static str] { &[#(#kinds),*] }
        }
    });
    let decide_fn_ident = format_ident!("decide_{}", pascal_case_to_snake_case(&command.name));

    quote! {
        #payload_tokens

        pub struct #marker_ident;

        #[::skilj::auto_register(BOUNDED_CONTEXT)]
        impl ::skilj::CommandType for #marker_ident {
            type Payload = #payload_ident;
            type Event = #event_type;
            const NAME: &'static str = #name_lit;
            #tag_fn
            #sensitive_fn
            #blob_fn
            #query_fn
            #rest_fn
            #agent_fn
            #description_fn
            #kinds_fn
            fn decide(
                payload: &Self::Payload,
                matching_events: &[Self::Event],
            ) -> ::skilj_core::shared::CommandDecision {
                #decide_fn_ident(payload, matching_events)
            }
        }
    }
}

/// The shared per-bounded-context event enum + its `BoundedContextEvent`
/// impl - Finding 1 from the [§16](../../docs/architecture.md#declarative-bounded-context-codegen-prototype) prototype: entirely mechanical, one
/// variant/match-arm per event type, with zero hand-judgement involved.
fn emit_event_enum(spec: &BoundedContextSpec, enum_ident: &syn::Ident) -> TokenStream {
    let variants = spec.event_types.iter().map(|e| {
        let variant_ident = format_ident!("{}", e.name);
        let payload_ident = format_ident!("{}Payload", e.name);
        quote! { #variant_ident(#payload_ident) }
    });
    let match_arms = spec.event_types.iter().map(|e| {
        let variant_ident = format_ident!("{}", e.name);
        let name_lit = &e.name;
        quote! {
            #name_lit => {
                Some(::serde_json::from_str(&event.payload).map(#enum_ident::#variant_ident))
            }
        }
    });

    quote! {
        pub enum #enum_ident {
            #(#variants),*
        }

        impl ::skilj_core::plugin::BoundedContextEvent for #enum_ident {
            fn try_from_event(
                event: &::skilj_core::event_store::Event,
            ) -> Option<Result<Self, ::serde_json::Error>> {
                match event.event_type.name.as_str() {
                    #(#match_arms)*
                    _ => None,
                }
            }
        }
    }
}

/// "DepositMoney" -> "deposit_money" - the naming convention
/// `emit_command_type`'s own generated `decide()` delegates through.
/// The bounded context's generated event enum's name - shared with
/// `spec::validate`'s collision check.
pub(crate) fn event_enum_name(bounded_context: &str) -> String {
    format!("{}Event", snake_case_to_pascal_case(bounded_context))
}

/// A payload field's identifier - a raw one (`r#type`) for a keyword,
/// which serde and schemars still name `type` on the wire.
/// `spec::validate` has already refused anything that can't be either.
fn field_ident(name: &str) -> syn::Ident {
    if crate::spec::is_keyword(name) {
        syn::Ident::new_raw(name, proc_macro2::Span::call_site())
    } else {
        format_ident!("{}", name)
    }
}

pub(crate) fn pascal_case_to_snake_case(s: &str) -> String {
    let mut result = String::new();
    for (i, c) in s.chars().enumerate() {
        if c.is_uppercase() {
            if i != 0 {
                result.push('_');
            }
            result.extend(c.to_lowercase());
        } else {
            result.push(c);
        }
    }
    result
}

/// "banking" -> "Banking", "my_context" -> "MyContext" - the shared
/// event enum's own name (`<PascalCase(bounded_context)>Event`).
fn snake_case_to_pascal_case(s: &str) -> String {
    s.split('_')
        .map(|word| {
            let mut chars = word.chars();
            match chars.next() {
                Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

#[cfg(test)]
mod blob_tests {
    use super::*;

    #[test]
    fn only_blob_typed_fields_are_declared_with_their_subject() {
        let fields: Vec<FieldSpec> = vec![
            FieldSpec {
                name: "id".to_string(),
                ty: FieldType::String,
            },
            FieldSpec {
                name: "doc".to_string(),
                ty: FieldType::Blob,
            },
            FieldSpec {
                name: "scan".to_string(),
                ty: FieldType::Blob,
            },
        ];
        let blobs = vec![BlobSpec {
            field: "scan".to_string(),
            subject_key: "customer".to_string(),
            subject_field: "id".to_string(),
        }];
        let emitted = blob_fields_fn(&fields, &blobs).unwrap().to_string();
        assert!(emitted.contains("BlobField :: new (\"doc\")"), "{emitted}");
        assert!(
            emitted.contains("BlobField :: with_subject (\"scan\" , \"customer\" , \"id\")"),
            "{emitted}"
        );
        assert!(blob_fields_fn(&fields[..1], &[]).is_none());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pascal_to_snake_case_handles_a_multi_word_name() {
        assert_eq!(pascal_case_to_snake_case("DepositMoney"), "deposit_money");
        assert_eq!(
            pascal_case_to_snake_case("MoneyDeposited"),
            "money_deposited"
        );
    }

    /// docs/architecture.md §263: the agent tool methods are emitted only
    /// when their keys are set, so a file without them generates what it
    /// did before.
    #[test]
    fn agent_tool_methods_are_emitted_only_when_set() {
        let model = |extra: &str| {
            format!(
                "bounded_context = \"shop\"\n[[event_type]]\nname = \"Placed\"\n\
                 [[command_type]]\nname = \"Place\"\nfields = [{{ name = \"id\", type = \"string\" }}]\n{extra}"
            )
        };
        let plain = crate::generate(&model("")).unwrap();
        for absent in ["agent_callable", "fn description", "rejection_kinds"] {
            assert!(!plain.contains(absent), "{absent} in {plain}");
        }
        let marked = crate::generate(&model(
            "agent_callable = true\ndescription = \"Places an order.\"\nrejection_kinds = [\"out_of_stock\", \"invalid_amount\"]\n",
        ))
        .unwrap();
        let flat: String = marked.split_whitespace().collect();
        assert!(flat.contains("fnagent_callable()->bool{true}"), "{marked}");
        assert!(
            flat.contains(r#"fndescription()->Option<&'staticstr>{Some("Placesanorder.")}"#),
            "{marked}"
        );
        assert!(
            flat.contains(
                r#"fnrejection_kinds()->&'static[&'staticstr]{&["out_of_stock","invalid_amount"]}"#
            ),
            "{marked}"
        );
    }

    #[test]
    fn snake_to_pascal_case_handles_a_single_and_multi_word_name() {
        assert_eq!(snake_case_to_pascal_case("banking"), "Banking");
        assert_eq!(snake_case_to_pascal_case("my_context"), "MyContext");
    }
}
