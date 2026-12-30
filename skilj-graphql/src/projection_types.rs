//! Generates one GraphQL `Object` type per registered `Projection`
//! (`Projection.schema`, a `schemars`-derived JSON Schema string) plus a
//! `ProjectionResult` union over all of them - `ProjectionQuery`'s own
//! wire shape (docs/architecture.md §5.1, and the plan at
//! `/home/gklijs/.claude/plans/serene-puzzling-pinwheel.md`). See
//! `resolvers::projection_query` for the one field that resolves into
//! this union, the same `FieldValue::owned_any(v).with_type(name)`
//! pattern `resolvers::token_revocation`'s `AccessToken` union already
//! uses.
//!
//! Verified against a real `schemars::schema_for!` output (1.x, this
//! workspace's pinned version, JSON Schema 2020-12): a required nested
//! struct field is `{"$ref": "#/$defs/Name"}`, resolved against the
//! schema's own *top-level* `"$defs"` map regardless of nesting depth
//! (never a second, nested `$defs` map); an *optional* `$ref`'d field
//! (a nested object or enum) instead wraps it as
//! `{"anyOf": [{"$ref": "#/$defs/Name"}, {"type": "null"}]}`, unwrapped
//! to the non-null member before the `$ref` handling below ever sees it.
//!
//! `schemars` 0.8, this crate's previously pinned version, used
//! `"#/definitions/Name"` and its top-level `"definitions"` map instead;
//! both are still checked, since a schema stored under 0.8 stays exactly
//! as it was written until its owning type is next re-registered.
//!
//! An optional *scalar*'s `type` may additionally appear as
//! `["T","null"]` (unchanged across both `schemars` versions), but
//! `required` array absence is the authoritative nullability signal this
//! module actually uses - matching
//! `skilj-core::event_store::schema_required`'s own convention,
//! reimplemented here rather than exposed from that module (a `pub`
//! widening purely to serve a type-generation concern `event_store`
//! itself has nothing to do with); a list is
//! `{"type":"array","items":{"type":"T"}}`.
//!
//! See the payload schema shape note above `entity CommandType` in
//! specs/skilj.allium (~line 332) for the contract this mapping assumes:
//! a scalar (optionally nullable), a list of scalars, or exactly one
//! level of a named nested shape whose own fields are scalars/lists of
//! scalars only - never a list of nested objects, never a second level
//! of nesting. That cap is stated but *not enforced* anywhere upstream
//! (the spec's own words: a schema outside it is "undefined rather than
//! defined-and-forbidden") - so a field this module doesn't recognise
//! (deeper nesting, a list of objects, an unrecognised `type`) renders
//! as an opaque JSON-encoded `String` field instead of panicking
//! `graphql_router()` for the whole server over one misbehaving
//! projection elsewhere. `$ref` resolution only ever happens at
//! `depth == 0` for the identical reason - refusing to recurse a second
//! level, rather than trusting a schema to actually honour the cap,
//! guards against runaway/cyclic `$ref` chains a hostile or buggy schema
//! could otherwise contain.
//!
//! Every generated field's `ctx.parent_value` downcasts to
//! `serde_json::Value` - the projection's own decoded state - both at
//! the top level and the one nested level, rather than `gql_types.rs`'s
//! per-static-Rust-type generics: there is no static Rust type behind
//! any of this, since a projection's `T::State` may not even exist as a
//! compiled Rust type in this process (see the doc comment above
//! `plugin::ProjectionDispatcher::default_state`) - the schema string is
//! all this module ever has.

use async_graphql::dynamic::{Enum, Field, FieldFuture, FieldValue, Object, TypeRef, Union};
use async_graphql::{Name, Value};
use serde_json::Map;
use skilj_core::db::{self, Pool};

/// The GraphQL type name one registered projection's state renders as,
/// before the schema's name prefix (docs/architecture.md §194) - shared by
/// `build` (which registers it) and `resolvers::projection_query` (which
/// tags its `FieldValue` with it), so both always agree. Bounded
/// context names are already constrained to a safe identifier pattern
/// (`bootstrap::valid_bounded_context_name`); projection names aren't,
/// and `_` in either part makes the result ambiguous - `build` rejects a
/// projection whose name comes out invalid or taken (`admit_type_names`),
/// and [`AdmittedProjections`] keeps the resolvers from rendering one.
pub fn graphql_type_name(bounded_context: &str, projection_name: &str) -> String {
    format!("{bounded_context}_{projection_name}")
}

/// The field every projection type has besides its state's: see
/// [`ProjectionInstance::as_of_sequence`].
const AS_OF_SEQUENCE_FIELD: &str = "asOfSequence";

/// What a projection type's own fields resolve against: one instance's
/// key and its decoded state. Nested shapes below it resolve against
/// their part of `state` directly.
#[derive(Clone)]
pub struct ProjectionInstance {
    /// The instance's key.
    pub key: String,
    /// The instance's decoded state.
    pub state: serde_json::Value,
    /// The sequence of the last event folded into `state`; `None` for an
    /// instance nothing has been folded into.
    pub as_of_sequence: Option<i64>,
}

/// Every registered projection's generated `Object` (including any
/// nested-shape `Object`s it needed), plus the `ProjectionResult` union
/// over every top-level one - `None` when nothing anywhere parsed to at
/// least one usable member. An empty union isn't valid to register, and
/// "nothing to offer" is a legitimate startup state - a fresh app with
/// no projections registered yet, not an error.
/// Which `(bounded_context, projection)` pairs [`build`] actually gave a
/// GraphQL type - registered as schema data, and checked by the
/// `projection` query and `projectionUpdates` subscription before they
/// render anything. Keyed by the pair, not the type name: an excluded
/// projection whose name *collided* would otherwise be rendered through
/// the other projection's type, since [`graphql_type_name`] gives both the
/// same name.
#[derive(Default)]
pub struct AdmittedProjections {
    pairs: std::collections::HashSet<(String, String)>,
    /// Each admitted projection by its (prefixed) type name, for
    /// `_entities`, whose representations name only the type.
    by_type: std::collections::HashMap<String, (String, String)>,
}

impl AdmittedProjections {
    /// The `(bounded_context, projection)` the type `type_name` was
    /// generated for, if it was admitted.
    pub fn by_type_name(&self, type_name: &str) -> Option<&(String, String)> {
        self.by_type.get(type_name)
    }

    /// `Ok` when `projection` of `bounded_context` has a type in this
    /// schema; otherwise a `projection_not_in_schema` error.
    pub fn require(&self, bounded_context: &str, projection: &str) -> async_graphql::Result<()> {
        if self
            .pairs
            .contains(&(bounded_context.to_string(), projection.to_string()))
        {
            return Ok(());
        }
        Err(crate::error::coded(
            "projection_not_in_schema",
            format!(
                "projection {bounded_context:?}/{projection:?} has no GraphQL type in this schema \
             (see the server log for why it was excluded)"
            ),
        ))
    }
}

/// Who a schema is built for: the bounded contexts whose projection types
/// it carries, and the capabilities held in them. A projection requiring
/// a capability is in the schema only for a caller holding it, so one
/// without it validates a query naming the type exactly as it would for a
/// type that does not exist (docs/architecture.md §138, §228), and the
/// root fields it carries (§265). Also the key the per-caller schemas are
/// cached under, so a caller gaining or losing an admin-level mapping is
/// served a different schema on its next request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Visibility {
    /// Bounded contexts whose projection types are served.
    pub contexts: std::collections::BTreeSet<String>,
    /// `(bounded context, capability)` pairs the caller holds.
    pub capabilities: std::collections::BTreeSet<(String, String)>,
    /// Which root fields the schema carries; [`RootFieldReach::All`], the
    /// default, for a caller with no credential.
    ///
    /// [`RootFieldReach::All`]: crate::root_fields::RootFieldReach::All
    pub reach: crate::root_fields::RootFieldReach,
}

impl Visibility {
    /// Whether `projection`, registered in `bounded_context`, is served.
    pub fn admits(&self, bounded_context: &str, requires_capability: Option<&str>) -> bool {
        self.contexts.contains(bounded_context)
            && requires_capability.is_none_or(|c| {
                self.capabilities
                    .contains(&(bounded_context.to_owned(), c.to_owned()))
            })
    }
}

/// Every registered projection's generated GraphQL types: their objects
/// and enums, the `ProjectionResult` union over them, and which projections
/// were admitted; `None` when no projection produced a type. `visible`:
/// only these bounded contexts' projections, for a caller who may not
/// learn that the others exist (docs/architecture.md §138); `None` for all
/// of them. `federated` makes each projection type a federation entity
/// keyed by its instance key (§194).
pub async fn build(
    pool: &Pool,
    visible: Option<&Visibility>,
    naming: &crate::naming::Naming,
    federated: bool,
) -> skilj_core::error::Result<Option<(Vec<Object>, Vec<Enum>, Union, AdmittedProjections)>> {
    let mut objects = Vec::new();
    let mut enums: Vec<Enum> = Vec::new();
    let mut union = Union::new(naming.ty("ProjectionResult"));
    let mut any = false;
    let mut taken_type_names = std::collections::HashSet::new();
    let mut admitted = AdmittedProjections::default();

    for bc in db::list_bounded_contexts(pool).await? {
        if visible.is_some_and(|visible| !visible.contexts.contains(&bc.name)) {
            continue;
        }
        let projections = match db::list_projection_headers(pool, &bc.name).await {
            Ok(projections) => projections,
            // docs/architecture.md §157: deleted since the listing above.
            Err(_) if db::get_bounded_context(pool, &bc.name).await?.is_none() => continue,
            Err(err) => return Err(err),
        };
        for projection in projections {
            if visible
                .is_some_and(|v| !v.admits(&bc.name, projection.requires_capability.as_deref()))
            {
                continue;
            }
            let type_name = naming.ty(&graphql_type_name(&bc.name, &projection.name));
            let Some(root): Option<serde_json::Value> =
                serde_json::from_str(&projection.schema).ok()
            else {
                tracing::warn!(
                    bounded_context = bc.name,
                    projection = projection.name,
                    "projection has an unparseable schema - excluded from ProjectionQuery \
                     this run"
                );
                continue;
            };
            let mut extra = Vec::new();
            let mut projection_enums = Vec::new();
            let Some(object) = object_from_schema_value(
                &type_name,
                &root,
                &root,
                0,
                &mut extra,
                &mut projection_enums,
            )
            .map(|object| if federated { keyed(object) } else { object }) else {
                tracing::warn!(
                    bounded_context = bc.name,
                    projection = projection.name,
                    "projection has no usable top-level properties - excluded from \
                     ProjectionQuery this run"
                );
                continue;
            };
            if let Err(reason) = admit_type_names(
                &mut taken_type_names,
                std::iter::once(object.type_name())
                    .chain(extra.iter().map(Object::type_name))
                    .chain(projection_enums.iter().map(Enum::type_name)),
            ) {
                tracing::warn!(
                    bounded_context = bc.name,
                    projection = projection.name,
                    "{reason} - projection excluded from ProjectionQuery this run"
                );
                continue;
            }
            union = union.possible_type(type_name.clone());
            objects.push(object);
            objects.extend(extra);
            enums.extend(projection_enums);
            admitted
                .pairs
                .insert((bc.name.clone(), projection.name.clone()));
            admitted.by_type.insert(
                type_name.clone(),
                (bc.name.clone(), projection.name.clone()),
            );
            any = true;
        }
    }

    if !any {
        return Ok(None);
    }
    Ok(Some((objects, enums, union, admitted)))
}

/// `object`, a projection's type, as a federation entity keyed by the
/// instance key (docs/architecture.md §194): `_entities` looks an instance
/// up by it, the way `projection(key:)` does.
fn keyed(object: Object) -> Object {
    use crate::federation::PROJECTION_KEY_FIELD;
    object
        .field(Field::new(
            PROJECTION_KEY_FIELD,
            TypeRef::named_nn(TypeRef::STRING),
            |ctx| {
                FieldFuture::new(async move {
                    let instance = ctx.parent_value.try_downcast_ref::<ProjectionInstance>()?;
                    Ok(Some(FieldValue::value(instance.key.clone())))
                })
            },
        ))
        .key(PROJECTION_KEY_FIELD)
}

/// Claims every GraphQL type name one projection generates, all or
/// nothing. `async_graphql`'s dynamic schema silently keeps only the
/// *last* type registered under a name, and generated names can collide
/// across projections: `{bounded_context}_{projection}` is ambiguous when
/// either part contains `_` (`a_b` + `c` and `a` + `b_c`), and a nested
/// shape's `{parent}_{field}` can equal another projection's top-level
/// name. A collision used to mean one projection's results silently came
/// back shaped as another's; an invalid name (a projection named
/// `order-summary`) produced a schema GraphQL clients can't parse.
/// Either way the later projection is now excluded, with the reason, the
/// same treatment an unparseable schema already gets.
fn admit_type_names<'a>(
    taken: &mut std::collections::HashSet<String>,
    names: impl Iterator<Item = &'a str>,
) -> Result<(), String> {
    let names: Vec<&str> = names.collect();
    let mut own = std::collections::HashSet::new();
    for name in &names {
        if !is_valid_graphql_name(name) {
            return Err(format!(
                "generated GraphQL type name {name:?} is not a valid GraphQL name"
            ));
        }
        if taken.contains(*name) || !own.insert(*name) {
            return Err(format!(
                "generated GraphQL type name {name:?} is already used by another projection's types"
            ));
        }
    }
    taken.extend(names.into_iter().map(String::from));
    Ok(())
}

/// GraphQL's `Name`: `/[_A-Za-z][_0-9A-Za-z]*/`, minus the `__` prefix
/// the spec reserves for introspection.
fn is_valid_graphql_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c == '_' || c.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
        && !name.starts_with("__")
}

/// `schema` describes the object being built right now (the whole
/// top-level schema at `depth == 0`, or one named `definitions` entry at
/// `depth == 1`); `root` is always the *whole* top-level schema, since
/// `$ref` targets always live in its `definitions` map regardless of how
/// deep the field referencing them is nested.
fn object_from_schema_value(
    type_name: &str,
    schema: &serde_json::Value,
    root: &serde_json::Value,
    depth: u8,
    extra_objects: &mut Vec<Object>,
    extra_enums: &mut Vec<Enum>,
) -> Option<Object> {
    let properties = schema.get("properties")?.as_object()?;
    if properties.is_empty() {
        return None;
    }
    let required = required_fields(schema);
    // `schemars` 1.x emits JSON Schema 2020-12, whose named-shapes map is
    // `$defs` - `definitions` was the draft-07 (schemars 0.8) name for the
    // same thing. Both are checked so a schema stored before a `schemars`
    // upgrade (still shaped the old way in the database until its owning
    // type is next re-registered) keeps resolving too.
    let definitions = root
        .get("$defs")
        .or_else(|| root.get("definitions"))
        .and_then(|v| v.as_object());

    let mut object = Object::new(type_name.to_string());
    let mut field_names = std::collections::HashSet::new();
    let mut added = 0usize;
    // The federation entity key (docs/architecture.md §194), reserved
    // whether or not this schema is a subgraph, so turning federation on
    // never changes which of a state's fields its type has.
    if depth == 0 {
        field_names.insert(crate::federation::PROJECTION_KEY_FIELD.to_string());
    }
    for (field_name, field_schema) in properties {
        // Same silent-overwrite hazard as `admit_type_names`, one level
        // down: `total_amount` and `totalAmount` both become
        // `totalAmount`, and a key like `total-amount` (a serde rename)
        // isn't a GraphQL name at all. Skipped before `build_field`, so no
        // nested type is ever named after it either.
        let gql_name = snake_to_camel(field_name);
        if !is_valid_graphql_name(&gql_name) || !field_names.insert(gql_name.clone()) {
            tracing::warn!(
                type_name,
                field = field_name.as_str(),
                "projection state field has no usable, unique GraphQL name - left out of \
                 ProjectionQuery"
            );
            continue;
        }
        let nullable = !required.contains(field_name);
        let field = build_field(
            type_name,
            field_name,
            field_schema,
            nullable,
            root,
            definitions,
            depth,
            extra_objects,
            extra_enums,
        );
        object = object.field(field);
        added += 1;
    }
    // A nested object with zero surviving fields would fail GraphQL schema
    // validation; return `None` so `build_field` degrades it to opaque JSON
    // `String` instead (docs/architecture.md §289).
    if depth > 0 && added == 0 {
        return None;
    }
    // docs/architecture.md §237: which events the served state reflects, for a
    // recipient to refer back to. A state's own field of this name stays.
    if depth == 0 && field_names.insert(AS_OF_SEQUENCE_FIELD.to_string()) {
        object = object.field(Field::new(
            AS_OF_SEQUENCE_FIELD,
            TypeRef::named(TypeRef::INT),
            |ctx| {
                FieldFuture::new(async move {
                    let instance = ctx.parent_value.try_downcast_ref::<ProjectionInstance>()?;
                    Ok(instance.as_of_sequence.map(FieldValue::value))
                })
            },
        ));
    }
    Some(object)
}

fn required_fields(schema: &serde_json::Value) -> Vec<String> {
    schema
        .get("required")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

/// A JSON Schema `"type"` value as one string - handles both the plain
/// `"string"` shape and the `["string","null"]` shape an `Option<T>`
/// field's `type` may carry (nullability itself is decided from
/// `required` instead - see this module's own doc comment - this only
/// recovers the *scalar* kind either shape names).
fn json_type_str(type_value: &serde_json::Value) -> Option<&str> {
    match type_value {
        serde_json::Value::String(s) => Some(s.as_str()),
        serde_json::Value::Array(arr) => {
            arr.iter().find_map(|v| v.as_str().filter(|s| *s != "null"))
        }
        _ => None,
    }
}

#[derive(Clone, Copy)]
enum ScalarKind {
    String,
    Int,
    Float,
    Boolean,
}

fn scalar_kind_and_name(type_str: &str) -> Option<(ScalarKind, &'static str)> {
    match type_str {
        "string" => Some((ScalarKind::String, TypeRef::STRING)),
        "integer" => Some((ScalarKind::Int, TypeRef::INT)),
        "number" => Some((ScalarKind::Float, TypeRef::FLOAT)),
        "boolean" => Some((ScalarKind::Boolean, TypeRef::BOOLEAN)),
        _ => None,
    }
}

fn scalar_json_to_value(raw: &serde_json::Value, kind: ScalarKind) -> Value {
    match kind {
        ScalarKind::String => raw
            .as_str()
            .map(|s| Value::from(s.to_string()))
            .unwrap_or(Value::Null),
        ScalarKind::Int => raw.as_i64().map(Value::from).unwrap_or(Value::Null),
        ScalarKind::Float => raw.as_f64().map(Value::from).unwrap_or(Value::Null),
        ScalarKind::Boolean => raw.as_bool().map(Value::from).unwrap_or(Value::Null),
    }
}

#[derive(Clone)]
enum FieldKind {
    Scalar(ScalarKind),
    ScalarList(ScalarKind),
    NestedObject,
    /// A `$ref` to a `{"type": "string", "enum": [...]}` definition - a
    /// real GraphQL `Enum` type was registered for it (see `build_field`'s
    /// `enum_values_from_schema` check), so the stored raw string needs
    /// `Value::from(Name::new(s))`, not a plain `String` `Value` - an
    /// async-graphql enum-typed field's resolved value is represented as
    /// `Value::Enum`, confirmed against `async-graphql`'s own vendored
    /// `dynamic::Enum` test (`enum_type`, `src/dynamic/enum.rs`). A stored
    /// value that isn't one of the enum's registered items (e.g. old data
    /// after a schema change removed a variant) surfaces as a real
    /// GraphQL field-level error, not a panic or a silent fallback - same
    /// "reject gracefully, not silently" register as the rest of this
    /// module, just realised as a typed GraphQL error here instead of an
    /// opaque-JSON degrade.
    Enum,
    /// A field shape this module doesn't recognise - see the module doc
    /// comment. Rendered as compact JSON text rather than dropped, so a
    /// caller sees *something* rather than a silently missing field.
    OpaqueJson,
}

/// `def_schema` is a `{"type": "string", "enum": [...]}` shape - a
/// `schemars`-rendered unit enum (`#[derive(JsonSchema)] enum Foo { A,
/// B }`), the same shape `skilj-core::event_store::classify` already
/// follows a bare `$ref` to treat as a plain string scalar leaf for
/// filtering purposes. Requires every enum member to actually be a
/// string (defensive - JSON Schema's own `"enum"` keyword technically
/// allows mixed types, `schemars`' unit-enum output never does) and at
/// least one member; anything else returns `None` so the caller falls
/// through to the existing opaque-JSON fallback instead of registering a
/// zero-member or non-string `Enum`, which wouldn't be valid GraphQL.
fn enum_values_from_schema(def_schema: &serde_json::Value) -> Option<Vec<String>> {
    if def_schema.get("type").and_then(json_type_str) != Some("string") {
        return None;
    }
    let values = def_schema.get("enum")?.as_array()?;
    if values.is_empty() {
        return None;
    }
    values
        .iter()
        .map(|v| v.as_str().map(String::from))
        .collect()
}

fn wrap(nullable: bool, name: String, list: bool) -> TypeRef {
    match (nullable, list) {
        (true, false) => TypeRef::named(name),
        (false, false) => TypeRef::named_nn(name),
        (true, true) => TypeRef::named_nn_list(name),
        (false, true) => TypeRef::named_nn_list_nn(name),
    }
}

/// snake_case → camelCase, matching what `async-graphql`'s own derive
/// macros already do by default (§5.1) - no new dependency for
/// something this mechanical.
fn snake_to_camel(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut capitalize_next = false;
    for ch in s.chars() {
        if ch == '_' {
            capitalize_next = true;
        } else if capitalize_next {
            result.extend(ch.to_uppercase());
            capitalize_next = false;
        } else {
            result.push(ch);
        }
    }
    result
}

#[allow(
    clippy::too_many_arguments,
    reason = "a recursive schema walk: its context and the objects and enums it collects are arguments"
)]
fn build_field(
    parent_type_name: &str,
    field_name: &str,
    field_schema: &serde_json::Value,
    nullable: bool,
    root: &serde_json::Value,
    definitions: Option<&Map<String, serde_json::Value>>,
    depth: u8,
    extra_objects: &mut Vec<Object>,
    extra_enums: &mut Vec<Enum>,
) -> Field {
    let gql_name = snake_to_camel(field_name);
    let json_key = field_name.to_string();

    // `schemars` 1.x wraps an *optional* `$ref`'d shape (a nested object
    // or enum, unlike a plain optional scalar - see the module doc
    // comment) in `{"anyOf": [{"$ref": "..."}, {"type": "null"}]}` rather
    // than embedding `$ref` directly the way a required one still does.
    // Unwrap to the non-null member so the `$ref` handling right below
    // never needs to know the difference - nullability itself is already
    // established via the `nullable` parameter (the `required` array),
    // never read back out of this shape.
    let field_schema = field_schema
        .get("anyOf")
        .and_then(|v| v.as_array())
        .and_then(|variants| {
            variants
                .iter()
                .find(|v| v.get("type").and_then(|t| t.as_str()) != Some("null"))
        })
        .unwrap_or(field_schema);

    // One level of a named nested shape (object or enum) - only ever
    // resolved starting from the top level (depth == 0); see the module
    // doc comment for why a second level falls through to the opaque
    // fallback instead of recursing.
    if depth == 0 {
        if let Some(def_name) = field_schema
            .get("$ref")
            .and_then(|v| v.as_str())
            .and_then(|r| r.rsplit('/').next())
        {
            if let Some(def_schema) = definitions.and_then(|defs| defs.get(def_name)) {
                let nested_type_name = format!("{parent_type_name}_{field_name}");
                if let Some(nested_object) = object_from_schema_value(
                    &nested_type_name,
                    def_schema,
                    root,
                    depth + 1,
                    extra_objects,
                    extra_enums,
                ) {
                    extra_objects.push(nested_object);
                    let ty = wrap(nullable, nested_type_name, false);
                    return dynamic_field(
                        gql_name,
                        ty,
                        json_key,
                        FieldKind::NestedObject,
                        depth == 0,
                    );
                }
                if let Some(values) = enum_values_from_schema(def_schema) {
                    // Namespaced by parent+field, same as `nested_type_name`
                    // above - avoids two unrelated projections' own enums
                    // (or two fields of the same projection referencing
                    // different Rust enum types with the same name)
                    // colliding on one shared GraphQL type name.
                    let enum_type_name = nested_type_name;
                    // Only well-formed GraphQL names reach the schema:
                    // async-graphql writes enum value names unquoted into
                    // the exported SDL, so a value containing a newline (or
                    // any non-name character) would inject arbitrary text
                    // at column 0 - and with a naming prefix, that text can
                    // appear before the real `type Subscription { ... }`
                    // block and win `type_block`'s first-match raw-text
                    // search, poisoning the federation SDL served via
                    // `_service { sdl }`. Values that fail the check are
                    // skipped; if none pass, the field falls through to the
                    // opaque-JSON fallback rather than registering an empty
                    // enum or raw attacker-chosen strings.
                    let valid_values: Vec<String> = values
                        .iter()
                        .filter(|v| is_valid_graphql_name(v))
                        .cloned()
                        .collect();
                    if !valid_values.is_empty() {
                        if !extra_enums.iter().any(|e| e.type_name() == enum_type_name) {
                            let mut enum_type = Enum::new(enum_type_name.clone());
                            for value in &valid_values {
                                enum_type = enum_type.item(value.clone());
                            }
                            extra_enums.push(enum_type);
                        }
                        let ty = wrap(nullable, enum_type_name, false);
                        return dynamic_field(gql_name, ty, json_key, FieldKind::Enum, depth == 0);
                    }
                    // Every value was an invalid GraphQL name - fall through
                    // to the opaque-JSON fallback below.
                }
            }
        }
    }

    let type_value = field_schema.get("type");

    if type_value.and_then(json_type_str) == Some("array") {
        if let Some((kind, scalar_name)) = field_schema
            .get("items")
            .and_then(|items| items.get("type"))
            .and_then(json_type_str)
            .and_then(scalar_kind_and_name)
        {
            let ty = wrap(nullable, scalar_name.to_string(), true);
            return dynamic_field(
                gql_name,
                ty,
                json_key,
                FieldKind::ScalarList(kind),
                depth == 0,
            );
        }
    } else if let Some(type_str) = type_value.and_then(json_type_str) {
        if let Some((kind, scalar_name)) = scalar_kind_and_name(type_str) {
            let ty = wrap(nullable, scalar_name.to_string(), false);
            return dynamic_field(gql_name, ty, json_key, FieldKind::Scalar(kind), depth == 0);
        }
    }

    // Unsupported shape - opaque JSON fallback, not a panic.
    let ty = wrap(nullable, TypeRef::STRING.to_string(), false);
    dynamic_field(gql_name, ty, json_key, FieldKind::OpaqueJson, depth == 0)
}

fn dynamic_field(
    gql_name: String,
    ty: TypeRef,
    json_key: String,
    kind: FieldKind,
    top_level: bool,
) -> Field {
    Field::new(gql_name, ty, move |ctx| {
        let json_key = json_key.clone();
        let kind = kind.clone();
        FieldFuture::new(async move {
            let parent = if top_level {
                &ctx.parent_value
                    .try_downcast_ref::<ProjectionInstance>()?
                    .state
            } else {
                ctx.parent_value.try_downcast_ref::<serde_json::Value>()?
            };
            Ok(render_field(parent.get(&json_key), &kind))
        })
    })
}

fn render_field<'a>(raw: Option<&serde_json::Value>, kind: &FieldKind) -> Option<FieldValue<'a>> {
    let raw = raw?;
    if raw.is_null() {
        return None;
    }
    match kind {
        FieldKind::Scalar(scalar) => Some(FieldValue::value(scalar_json_to_value(raw, *scalar))),
        FieldKind::ScalarList(scalar) => {
            let items = raw
                .as_array()?
                .iter()
                .map(|v| FieldValue::value(scalar_json_to_value(v, *scalar)));
            Some(FieldValue::list(items))
        }
        // No `.with_type(...)` here - unlike the top-level `projection`
        // field's own `ProjectionResult` union dispatch
        // (`resolvers::projection_query`), a nested-object field's
        // declared GraphQL type is already the one concrete `Object`
        // `build_field` generated for it - there's no polymorphic choice
        // left for a resolver to disambiguate at runtime.
        FieldKind::NestedObject => Some(FieldValue::owned_any(raw.clone())),
        // `Value::from(Name::new(s))`, not `Value::from(s.to_string())` -
        // see `FieldKind::Enum`'s own doc comment for why a plain String
        // `Value` is the wrong representation for an enum-typed field.
        FieldKind::Enum => raw
            .as_str()
            .map(|s| FieldValue::value(Value::from(Name::new(s)))),
        FieldKind::OpaqueJson => Some(FieldValue::value(Value::from(raw.to_string()))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_graphql::dynamic::Schema;

    /// A real `schemars::schema_for!` output (0.8) for a struct with a
    /// required `i64`, an optional `String`, a `Vec<String>`, and a
    /// nested struct field - captured directly from running
    /// `schemars::schema_for!` against that exact shape (see this
    /// module's own doc comment), not hand-written, so this test exerts
    /// the real shape the mapping has to handle, not an idealised one.
    const ACCOUNT_BALANCE_SCHEMA: &str = r##"{
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "AccountBalanceState",
        "type": "object",
        "required": ["address", "tags", "total"],
        "properties": {
            "address": { "$ref": "#/definitions/Address" },
            "label": { "type": ["string", "null"] },
            "tags": { "type": "array", "items": { "type": "string" } },
            "total": { "type": "integer", "format": "int64" }
        },
        "definitions": {
            "Address": {
                "type": "object",
                "required": ["country"],
                "properties": {
                    "country": { "type": "string" },
                    "zip": { "type": ["string", "null"] }
                }
            }
        }
    }"##;

    /// Builds a throwaway one-field `Query` around a single generated
    /// projection object, so the whole scalar/nullable/list/nested-object
    /// pipeline can be exercised via a real GraphQL execution rather than
    /// reaching into `Object`/`Field` internals.
    async fn execute_against(
        type_name: &str,
        schema_json: &str,
        state_json: &str,
        query: &str,
    ) -> async_graphql::Value {
        let root: serde_json::Value = serde_json::from_str(schema_json).unwrap();
        let mut extra = Vec::new();
        let mut extra_enums = Vec::new();
        let object =
            object_from_schema_value(type_name, &root, &root, 0, &mut extra, &mut extra_enums)
                .expect("test schema always has usable top-level properties");

        let state: serde_json::Value = serde_json::from_str(state_json).unwrap();
        // No `.with_type(...)` here, unlike the real resolver
        // (`resolvers::projection_query`) - that's only meaningful when
        // the field's declared type is a union/interface being resolved
        // polymorphically; `value` here is declared as the concrete
        // generated `Object` directly, so a plain `owned_any` is correct.
        let query_object = Object::new("Query").field(Field::new(
            "value",
            TypeRef::named_nn(type_name),
            move |_ctx| {
                let state = state.clone();
                FieldFuture::new(async move {
                    Ok(Some(FieldValue::owned_any(ProjectionInstance {
                        key: String::new(),
                        state,
                        as_of_sequence: None,
                    })))
                })
            },
        ));

        let mut builder = Schema::build(query_object.type_name(), None, None)
            .register(query_object)
            .register(object);
        for nested in extra {
            builder = builder.register(nested);
        }
        for enum_type in extra_enums {
            builder = builder.register(enum_type);
        }
        let schema = builder.finish().expect("test schema is well-formed");

        let response = schema.execute(query).await;
        assert!(
            response.errors.is_empty(),
            "GraphQL errors: {:?}",
            response.errors
        );
        response.data
    }

    #[test]
    fn scalar_nullable_list_and_nested_object_all_map_correctly() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let data = execute_against(
                "Banking_AccountBalance",
                ACCOUNT_BALANCE_SCHEMA,
                r#"{"total":25,"label":null,"tags":["a","b"],"address":{"country":"NL","zip":null}}"#,
                "{ value { total label tags address { country zip } } }",
            )
            .await;
            assert_eq!(
                data,
                async_graphql::value!({
                    "value": {
                        "total": 25,
                        "label": null,
                        "tags": ["a", "b"],
                        "address": { "country": "NL", "zip": null }
                    }
                })
            );
        });
    }

    /// A real `schemars::schema_for!` output (1.x, this crate's currently
    /// pinned version, JSON Schema 2020-12) for the same shape
    /// `ACCOUNT_BALANCE_SCHEMA` above captures under 0.8 - captured
    /// directly from running `schemars::schema_for!`, not hand-written -
    /// plus one *optional* nested struct field, to exercise the `anyOf`
    /// wrapping 1.x uses for those (see this module's own doc comment):
    /// `$defs` rather than `definitions`, and `address_or_none`'s
    /// `{"anyOf": [{"$ref": ...}, {"type": "null"}]}` rather than a bare
    /// `$ref`.
    const ACCOUNT_BALANCE_SCHEMA_V1: &str = r##"{
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "AccountBalanceState",
        "type": "object",
        "required": ["address", "tags", "total"],
        "properties": {
            "address": { "$ref": "#/$defs/Address" },
            "address_or_none": {
                "anyOf": [{ "$ref": "#/$defs/Address" }, { "type": "null" }]
            },
            "label": { "type": ["string", "null"] },
            "tags": { "type": "array", "items": { "type": "string" } },
            "total": { "type": "integer", "format": "int64" }
        },
        "$defs": {
            "Address": {
                "type": "object",
                "required": ["country"],
                "properties": {
                    "country": { "type": "string" },
                    "zip": { "type": ["string", "null"] }
                }
            }
        }
    }"##;

    #[test]
    fn schemars_1x_defs_and_anyof_wrapped_optional_refs_both_resolve() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let data = execute_against(
                "Banking_AccountBalance",
                ACCOUNT_BALANCE_SCHEMA_V1,
                r#"{"total":25,"label":null,"tags":["a","b"],
                    "address":{"country":"NL","zip":null},
                    "address_or_none":{"country":"BE","zip":"1000"}}"#,
                "{ value { total label tags \
                   address { country zip } \
                   addressOrNone { country zip } } }",
            )
            .await;
            assert_eq!(
                data,
                async_graphql::value!({
                    "value": {
                        "total": 25,
                        "label": null,
                        "tags": ["a", "b"],
                        "address": { "country": "NL", "zip": null },
                        "addressOrNone": { "country": "BE", "zip": "1000" }
                    }
                })
            );
        });
    }

    /// A real `schemars::schema_for!` output (0.8) for a struct with an
    /// `i64` field and a unit-enum field - captured directly from running
    /// `schemars::schema_for!` against
    /// `enum OrderStatus { Pending, Shipped, Delivered }`, not
    /// hand-written, same discipline as `ACCOUNT_BALANCE_SCHEMA` above.
    const ORDER_STATE_SCHEMA: &str = r##"{
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "OrderState",
        "type": "object",
        "required": ["status", "total"],
        "properties": {
            "status": { "$ref": "#/definitions/OrderStatus" },
            "total": { "type": "integer", "format": "int64" }
        },
        "definitions": {
            "OrderStatus": {
                "type": "string",
                "enum": ["Pending", "Shipped", "Delivered"]
            }
        }
    }"##;

    #[test]
    fn a_unit_enum_field_renders_as_a_real_graphql_enum_not_an_opaque_string() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let data = execute_against(
                "Orders_OrderState",
                ORDER_STATE_SCHEMA,
                r#"{"total":3,"status":"Shipped"}"#,
                "{ value { total status } }",
            )
            .await;
            assert_eq!(
                data,
                async_graphql::value!({ "value": { "total": 3, "status": "Shipped" } })
            );
        });
    }

    #[test]
    fn the_enum_field_is_a_real_enum_type_in_the_schema_not_a_string() {
        let root: serde_json::Value = serde_json::from_str(ORDER_STATE_SCHEMA).unwrap();
        let mut extra = Vec::new();
        let mut extra_enums = Vec::new();
        object_from_schema_value(
            "Orders_OrderState",
            &root,
            &root,
            0,
            &mut extra,
            &mut extra_enums,
        )
        .expect("test schema always has usable top-level properties");
        assert_eq!(extra_enums.len(), 1, "exactly one Enum type registered");
        assert_eq!(extra_enums[0].type_name(), "Orders_OrderState_status");
    }

    #[test]
    fn a_stored_value_no_longer_in_the_enum_is_a_real_graphql_error_not_a_silent_fallback() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let root: serde_json::Value = serde_json::from_str(ORDER_STATE_SCHEMA).unwrap();
            let mut extra = Vec::new();
            let mut extra_enums = Vec::new();
            let object = object_from_schema_value(
                "Orders_OrderState",
                &root,
                &root,
                0,
                &mut extra,
                &mut extra_enums,
            )
            .unwrap();
            let state: serde_json::Value =
                serde_json::from_str(r#"{"total":1,"status":"Cancelled"}"#).unwrap();
            let query_object = Object::new("Query").field(Field::new(
                "value",
                TypeRef::named_nn("Orders_OrderState"),
                move |_ctx| {
                    let state = state.clone();
                    FieldFuture::new(async move {
                        Ok(Some(FieldValue::owned_any(ProjectionInstance {
                            key: String::new(),
                            state,
                            as_of_sequence: None,
                        })))
                    })
                },
            ));
            let mut builder = Schema::build(query_object.type_name(), None, None)
                .register(query_object)
                .register(object);
            for enum_type in extra_enums {
                builder = builder.register(enum_type);
            }
            let schema = builder.finish().expect("test schema is well-formed");
            let response = schema.execute("{ value { total status } }").await;
            assert!(
                !response.errors.is_empty(),
                "a stale/unrecognised enum value must surface as a real GraphQL error"
            );
        });
    }

    #[test]
    fn a_required_field_omitted_from_the_selection_set_does_not_break_the_rest() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let data = execute_against(
                "Banking_AccountBalance",
                ACCOUNT_BALANCE_SCHEMA,
                r#"{"total":7,"tags":[],"address":{"country":"BE"}}"#,
                "{ value { total tags } }",
            )
            .await;
            assert_eq!(
                data,
                async_graphql::value!({ "value": { "total": 7, "tags": [] } })
            );
        });
    }

    #[test]
    fn an_unrecognised_field_shape_falls_back_to_an_opaque_json_string() {
        // A list of nested objects - explicitly out of scope per the
        // payload schema shape note (specs/skilj.allium, ~line 341: "a
        // nested shape may only be the type of a single field, never the
        // element type of a list") - must not panic schema generation.
        const SCHEMA: &str = r##"{
            "type": "object",
            "required": ["items"],
            "properties": {
                "items": { "type": "array", "items": { "$ref": "#/definitions/Item" } }
            },
            "definitions": {
                "Item": { "type": "object", "properties": { "n": { "type": "integer" } } }
            }
        }"##;
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let data = execute_against(
                "Weird_Projection",
                SCHEMA,
                r#"{"items":[{"n":1},{"n":2}]}"#,
                "{ value { items } }",
            )
            .await;
            assert_eq!(
                data,
                async_graphql::value!({ "value": { "items": r#"[{"n":1},{"n":2}]"# } })
            );
        });
    }

    #[test]
    fn a_schema_with_no_top_level_properties_is_skipped() {
        assert!(object_from_schema_value(
            "Empty_Projection",
            &serde_json::json!({ "type": "object", "properties": {} }),
            &serde_json::json!({ "type": "object", "properties": {} }),
            0,
            &mut Vec::new(),
            &mut Vec::new(),
        )
        .is_none());
    }

    #[test]
    fn snake_to_camel_converts_multi_word_field_names() {
        assert_eq!(snake_to_camel("total"), "total");
        assert_eq!(snake_to_camel("account_total"), "accountTotal");
        assert_eq!(snake_to_camel("a_b_c"), "aBC");
    }

    #[test]
    fn graphql_names_follow_the_spec_grammar() {
        for valid in ["a", "_a", "Order", "shop_Order_items", "a1"] {
            assert!(is_valid_graphql_name(valid), "{valid}");
        }
        for invalid in ["", "1a", "order-summary", "a b", "__Type", "é"] {
            assert!(!is_valid_graphql_name(invalid), "{invalid}");
        }
    }

    #[test]
    fn colliding_or_invalid_type_names_exclude_the_later_projection_whole() {
        let mut taken = std::collections::HashSet::new();
        // bounded context `a_b` + projection `c`, with one nested shape.
        admit_type_names(&mut taken, ["a_b_c", "a_b_c_items"].into_iter()).unwrap();
        // bounded context `a` + projection `b_c`: the same top-level name.
        let err = admit_type_names(&mut taken, ["a_b_c", "a_b_c_other"].into_iter()).unwrap_err();
        assert!(err.contains("\"a_b_c\""), "{err}");
        // A top-level name equal to an earlier nested one.
        assert!(admit_type_names(&mut taken, ["a_b_c_items"].into_iter()).is_err());
        // All or nothing: the rejected projection's other name wasn't claimed.
        admit_type_names(&mut taken, ["a_b_c_other"].into_iter()).unwrap();
        assert!(admit_type_names(&mut taken, ["shop_order-summary"].into_iter()).is_err());
    }

    #[test]
    fn a_field_without_a_usable_unique_graphql_name_is_left_out() {
        let schema = serde_json::json!({
            "properties": {
                "total_amount": { "type": "integer" },
                "totalAmount": { "type": "integer" },
                "net-amount": { "type": "integer" },
                "status": { "type": "string" },
            }
        });
        let object = object_from_schema_value(
            "shop_Order",
            &schema,
            &schema,
            0,
            &mut Vec::new(),
            &mut Vec::new(),
        )
        .unwrap();
        let sdl = async_graphql::dynamic::Schema::build("Query", None, None)
            .register(Object::new("Query").field(Field::new(
                "order",
                TypeRef::named("shop_Order"),
                |_| FieldFuture::new(async { Ok(None::<FieldValue>) }),
            )))
            .register(object)
            .finish()
            .unwrap()
            .sdl();
        assert!(sdl.contains("totalAmount: Int"), "{sdl}");
        assert_eq!(sdl.matches("totalAmount").count(), 1, "{sdl}");
        assert!(!sdl.contains("net"), "{sdl}");
        assert!(sdl.contains("status: String"), "{sdl}");
    }

    /// Builds a one-field `Query` schema around a single generated
    /// projection object with an enum whose values include a poisoned
    /// entry, so the SDL the fix exports can be inspected for injection.
    fn build_schema_with_enum(type_name: &str, enum_values: &[&str]) -> String {
        let enum_arr: Vec<serde_json::Value> =
            enum_values.iter().map(|v| serde_json::json!(v)).collect();
        let schema = serde_json::json!({
            "type": "object",
            "required": ["status"],
            "properties": {
                "status": { "$ref": "#/$defs/Status" }
            },
            "$defs": {
                "Status": {
                    "type": "string",
                    "enum": enum_arr
                }
            }
        });
        let root = schema.clone();
        let mut extra = Vec::new();
        let mut extra_enums = Vec::new();
        let object =
            object_from_schema_value(type_name, &root, &root, 0, &mut extra, &mut extra_enums)
                .expect("schema has usable top-level properties");
        let mut builder = Schema::build("Query", None, None)
            .register(Object::new("Query").field(Field::new(
                "value",
                TypeRef::named_nn(type_name),
                |_| FieldFuture::new(async { Ok(None::<FieldValue>) }),
            )))
            .register(object);
        for enum_type in extra_enums {
            builder = builder.register(enum_type);
        }
        builder.finish().expect("schema is well-formed").sdl()
    }

    #[test]
    fn an_enum_value_with_a_newline_is_not_registered_into_the_sdl() {
        // Reproduces the federation SDL poisoning exploit: an enum value
        // containing newlines would be written unquoted into the exported
        // SDL by async-graphql, injecting `type Subscription { ... }` at
        // column 0. With a naming prefix the injected block sorts before
        // the real one and `type_block` copies it into the published SDL.
        let sdl = build_schema_with_enum(
            "Ledgerpoisonctx_state",
            &["ACTIVE", "A\ntype Subscription {\n\tb: Int\n}\nB"],
        );
        assert!(
            sdl.contains("ACTIVE"),
            "valid enum value must still be registered: {sdl}"
        );
        assert!(
            !sdl.contains("type Subscription"),
            "poisoned enum value leaked into SDL as a type definition: {sdl}"
        );
        assert!(
            !sdl.contains("A\ntype Subscription"),
            "poisoned enum value leaked into SDL: {sdl}"
        );
    }

    #[test]
    fn a_mix_of_valid_and_invalid_enum_values_registers_only_the_valid_ones() {
        let sdl = build_schema_with_enum(
            "Mixed_status",
            &["PENDING", "1invalid", "SHIPPED", "a\nb", "DELIVERED"],
        );
        for valid in ["PENDING", "SHIPPED", "DELIVERED"] {
            assert!(
                sdl.contains(valid),
                "valid value {valid} missing from SDL: {sdl}"
            );
        }
        assert!(!sdl.contains("1invalid"), "invalid value leaked: {sdl}");
        assert!(!sdl.contains("a\nb"), "invalid value leaked: {sdl}");
    }

    #[test]
    fn an_enum_where_every_value_is_invalid_falls_back_to_opaque_json() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["status"],
            "properties": {
                "status": { "$ref": "#/$defs/Status" }
            },
            "$defs": {
                "Status": {
                    "type": "string",
                    "enum": ["A\ntype Subscription {\n\tb: Int\n}\nB", "1invalid", "a b"]
                }
            }
        });
        let root = schema.clone();
        let mut extra = Vec::new();
        let mut extra_enums = Vec::new();
        let object = object_from_schema_value(
            "Allpoison_state",
            &root,
            &root,
            0,
            &mut extra,
            &mut extra_enums,
        )
        .expect("schema has usable top-level properties");
        assert!(
            extra_enums.is_empty(),
            "no enum should be registered when all values are invalid: {extra_enums:?}"
        );
        let mut builder = Schema::build("Query", None, None)
            .register(Object::new("Query").field(Field::new(
                "value",
                TypeRef::named_nn("Allpoison_state"),
                |_| FieldFuture::new(async { Ok(None::<FieldValue>) }),
            )))
            .register(object);
        for obj in extra {
            builder = builder.register(obj);
        }
        let sdl = builder.finish().expect("schema is well-formed").sdl();
        assert!(
            sdl.contains("status: String"),
            "field should fall back to opaque JSON String: {sdl}"
        );
        assert!(
            !sdl.contains("type Subscription"),
            "injected text must not appear: {sdl}"
        );
    }

    #[test]
    fn a_valid_enum_is_unaffected_by_the_validation_fix() {
        let sdl = build_schema_with_enum("Valid_state", &["PENDING", "SHIPPED", "DELIVERED"]);
        for value in ["PENDING", "SHIPPED", "DELIVERED"] {
            assert!(
                sdl.contains(value),
                "valid enum value {value} missing: {sdl}"
            );
        }
        assert!(
            sdl.contains("enum Valid_state_status"),
            "enum type should be registered: {sdl}"
        );
    }

    /// End-to-end reproduction of the federation SDL poisoning exploit:
    /// builds a schema from a poisoned projection schema (with a naming
    /// prefix, as the federated configuration uses), exports both the
    /// plain and published federation SDL, and verifies the poisoned enum
    /// value did not inject a fake `type Subscription { ... }` block.
    #[test]
    fn e2e_poisoned_enum_does_not_inject_subscription_block_into_published_sdl() {
        use crate::federation::published_sdl;
        use async_graphql::dynamic::{Subscription, SubscriptionField, SubscriptionFieldFuture};

        let poisoned_schema = serde_json::json!({
            "type": "object",
            "properties": {
                "status": { "$ref": "#/$defs/Status" }
            },
            "$defs": {
                "Status": {
                    "type": "string",
                    "enum": ["ACTIVE", "A\ntype Subscription {\n\tb: Int\n}\nB"]
                }
            }
        });
        let root = poisoned_schema.clone();
        let mut extra = Vec::new();
        let mut extra_enums = Vec::new();
        let object = object_from_schema_value(
            "Ledgerpoisonctx_state",
            &root,
            &root,
            0,
            &mut extra,
            &mut extra_enums,
        )
        .expect("schema has usable top-level properties");

        let subscription = Subscription::new("Subscription").field(SubscriptionField::new(
            "allEvents",
            TypeRef::named_nn(TypeRef::INT),
            |_| {
                SubscriptionFieldFuture::new(async {
                    Ok(async_graphql::futures_util::stream::empty::<
                        async_graphql::Result<FieldValue<'static>>,
                    >())
                })
            },
        ));
        let query = Object::new("Query").field(Field::new(
            "value",
            TypeRef::named_nn("Ledgerpoisonctx_state"),
            |_| FieldFuture::new(async { Ok(None::<FieldValue>) }),
        ));

        let mut builder = Schema::build("Query", None, Some("Subscription"))
            .register(query)
            .register(object)
            .register(subscription);
        for enum_type in extra_enums {
            builder = builder.register(enum_type);
        }
        for obj in extra {
            builder = builder.register(obj);
        }
        let schema = builder.finish().expect("schema should be well-formed");

        let sdl = schema.sdl();
        assert!(
            !sdl.contains("type Subscription {\n\tb: Int\n}"),
            "poisoned enum value leaked into SDL as a fake Subscription type:\n{sdl}"
        );
        assert!(
            sdl.contains("type Subscription {"),
            "real Subscription type missing from SDL:\n{sdl}"
        );

        let published = published_sdl(&schema);
        let count = published.matches("type Subscription {").count();
        assert_eq!(
            count, 1,
            "published SDL should have exactly one Subscription type, got {count}:\n{published}"
        );
        assert!(
            published.contains("allEvents"),
            "published SDL should contain the real allEvents field:\n{published}"
        );
        assert!(
            !published.contains("type Subscription {\n\tb: Int\n}"),
            "published SDL contains the fake Subscription block:\n{published}"
        );
    }

    #[test]
    fn nested_object_all_invalid_fields_falls_back_to_string() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "details": { "$ref": "#/$defs/Details" }
            },
            "$defs": {
                "Details": {
                    "type": "object",
                    "properties": {
                        "total-amount": { "type": "integer" },
                        "1invalid": { "type": "string" },
                        "bad field": { "type": "boolean" }
                    }
                }
            }
        });
        let mut extra = Vec::new();
        let mut extra_enums = Vec::new();
        let object = object_from_schema_value(
            "shop_Order",
            &schema,
            &schema,
            0,
            &mut extra,
            &mut extra_enums,
        )
        .expect("top-level schema includes asOfSequence");
        assert!(
            extra.is_empty(),
            "all-invalid nested object must not be registered: {extra:?}"
        );
        assert!(extra_enums.is_empty());
        let mut builder = Schema::build("Query", None, None)
            .register(Object::new("Query").field(Field::new(
                "order",
                TypeRef::named("shop_Order"),
                |_| FieldFuture::new(async { Ok(None::<FieldValue>) }),
            )))
            .register(object);
        for nested in extra {
            builder = builder.register(nested);
        }
        let sdl = builder
            .finish()
            .expect("schema must validate when nested object degrades to String")
            .sdl();
        assert!(sdl.contains("details: String"), "{sdl}");
        assert!(!sdl.contains("shop_Order_details"), "{sdl}");
    }

    #[test]
    fn nested_object_mixed_valid_and_invalid_keeps_valid() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "address": { "$ref": "#/$defs/Address" }
            },
            "$defs": {
                "Address": {
                    "type": "object",
                    "properties": {
                        "country": { "type": "string" },
                        "zip-code": { "type": "string" }
                    }
                }
            }
        });
        let mut extra = Vec::new();
        let mut extra_enums = Vec::new();
        let object = object_from_schema_value(
            "shop_Order",
            &schema,
            &schema,
            0,
            &mut extra,
            &mut extra_enums,
        )
        .expect("top-level schema includes asOfSequence");
        assert_eq!(extra.len(), 1);
        assert!(extra_enums.is_empty());
        let mut builder = Schema::build("Query", None, None)
            .register(Object::new("Query").field(Field::new(
                "order",
                TypeRef::named("shop_Order"),
                |_| FieldFuture::new(async { Ok(None::<FieldValue>) }),
            )))
            .register(object);
        for nested in extra {
            builder = builder.register(nested);
        }
        let sdl = builder.finish().expect("schema must validate").sdl();
        assert!(sdl.contains("address: shop_Order_address"), "{sdl}");
        assert!(sdl.contains("country: String"), "{sdl}");
        assert!(!sdl.contains("zip-code"), "{sdl}");
        assert!(!sdl.contains("zipCode"), "{sdl}");
    }

    #[test]
    fn nested_object_duplicate_camel_case_and_invalid_keeps_one() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "totals": { "$ref": "#/$defs/Totals" }
            },
            "$defs": {
                "Totals": {
                    "type": "object",
                    "properties": {
                        "total_amount": { "type": "integer" },
                        "totalAmount": { "type": "integer" },
                        "net-amount": { "type": "integer" }
                    }
                }
            }
        });
        let mut extra = Vec::new();
        let mut extra_enums = Vec::new();
        let object = object_from_schema_value(
            "shop_Order",
            &schema,
            &schema,
            0,
            &mut extra,
            &mut extra_enums,
        )
        .expect("top-level schema includes asOfSequence");
        assert_eq!(extra.len(), 1);
        assert!(extra_enums.is_empty());
        let mut builder = Schema::build("Query", None, None)
            .register(Object::new("Query").field(Field::new(
                "order",
                TypeRef::named("shop_Order"),
                |_| FieldFuture::new(async { Ok(None::<FieldValue>) }),
            )))
            .register(object);
        for nested in extra {
            builder = builder.register(nested);
        }
        let sdl = builder.finish().expect("schema must validate").sdl();
        assert!(sdl.contains("totals: shop_Order_totals"), "{sdl}");
        assert!(sdl.contains("totalAmount: Int"), "{sdl}");
        assert_eq!(sdl.matches("totalAmount").count(), 1, "{sdl}");
        assert!(!sdl.contains("net"), "{sdl}");
    }

    #[test]
    fn nested_object_direct_depth_one_returns_none() {
        let def_schema = serde_json::json!({
            "type": "object",
            "properties": {
                "total-amount": { "type": "integer" }
            }
        });
        let root = serde_json::json!({
            "type": "object",
            "properties": {
                "details": { "$ref": "#/$defs/Details" }
            },
            "$defs": {
                "Details": def_schema.clone()
            }
        });
        let mut extra = Vec::new();
        let mut extra_enums = Vec::new();
        let nested = object_from_schema_value(
            "shop_Order_details",
            &def_schema,
            &root,
            1,
            &mut extra,
            &mut extra_enums,
        );
        assert!(
            nested.is_none(),
            "depth > 0 with zero surviving fields must return None"
        );
        assert!(extra.is_empty());
        assert!(extra_enums.is_empty());
    }

    #[test]
    fn top_level_object_all_invalid_fields_keeps_as_of_sequence() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "total-amount": { "type": "integer" }
            }
        });
        let mut extra = Vec::new();
        let mut extra_enums = Vec::new();
        let object = object_from_schema_value(
            "shop_Order",
            &schema,
            &schema,
            0,
            &mut extra,
            &mut extra_enums,
        )
        .expect("depth == 0 must stay Some and keep asOfSequence when all properties are invalid");
        assert!(extra.is_empty());
        assert!(extra_enums.is_empty());
        let sdl = Schema::build("Query", None, None)
            .register(Object::new("Query").field(Field::new(
                "order",
                TypeRef::named("shop_Order"),
                |_| FieldFuture::new(async { Ok(None::<FieldValue>) }),
            )))
            .register(object)
            .finish()
            .expect("top-level object with asOfSequence must validate")
            .sdl();
        assert!(sdl.contains("asOfSequence: Int"), "{sdl}");
        assert!(!sdl.contains("total-amount"), "{sdl}");
        assert!(!sdl.contains("totalAmount"), "{sdl}");
    }
}
