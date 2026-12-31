//! `/graphql` as an Apollo Federation v2 subgraph (docs/architecture.md
//! §194, `surface FederatedSubgraph` in specs/skilj.allium).
//!
//! Turned on with [`FederationOptions`], a builder choice rather than a
//! second endpoint. Every schema `/graphql` serves then:
//! - names its types and root fields under the options' prefix
//!   ([`crate::naming::Naming`]), so neither a second skilj service nor
//!   another subgraph's `Role` collides with them;
//! - marks the root fields a grant doesn't face at read or write level,
//!   and every type only they reach, `@inaccessible`: still callable
//!   directly, absent from the supergraph;
//! - makes each projection type an entity, keyed by `projectionKey`, and
//!   answers `_entities` through the same lookup and checks as
//!   `projection`.
//!
//! What a router composes is the *published* description
//! ([`published_sdl`]): the schema for the bounded contexts the options
//! publish, minus any made from a template, whoever asks. Queries still
//! run against the caller's own schema (docs/architecture.md §138).

use crate::naming::Naming;
use crate::root_fields::RootFieldTier;
use async_graphql::dynamic::{Field, FieldFuture, FieldValue, Object, Schema, Type, TypeRef};
use async_graphql::parser::types::{
    BaseType, DocumentOperations, ExecutableDocument, Selection, ServiceDocument, TypeKind,
    TypeSystemDefinition,
};
use std::collections::{BTreeSet, HashMap, HashSet};

/// See the module doc comment. Built with [`FederationOptions::new`] and
/// handed to `skilj::SkiljBuilder::graphql_federation`.
#[derive(Clone, Debug, Default)]
pub struct FederationOptions {
    prefix: String,
    published: BTreeSet<String>,
}

impl FederationOptions {
    /// No prefix, nothing published: `/graphql` is a subgraph whose
    /// description names no bounded context.
    pub fn new() -> Self {
        Self::default()
    }

    /// The prefix every type and root field gets - see
    /// [`Naming::new`] for what it may be and how it's applied.
    /// `SkiljBuilder::build()` refuses an invalid one.
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    /// Names `bounded_context` in the published description. One made
    /// from a template is left out even when named here (`@guarantee
    /// TenantsAreNeverPublished`), and `build()` warns about it.
    pub fn publish(mut self, bounded_context: impl Into<String>) -> Self {
        self.published.insert(bounded_context.into());
        self
    }

    /// The bounded contexts [`publish`](Self::publish) named.
    pub fn published(&self) -> &BTreeSet<String> {
        &self.published
    }

    /// The naming the prefix makes, or why the prefix is invalid.
    pub fn naming(&self) -> Result<Naming, String> {
        Naming::new(&self.prefix)
    }
}

/// Whether the root field skilj calls `name` (before the prefix) is
/// published: those a grant faces at read or write level (`@guarantee
/// OnlyGrantFacingSurfacesArePublished`), the [`RootFieldTier::Read`]
/// fields of [`crate::root_fields::ROOT_FIELD_TIERS`] - `ProjectionQuery`,
/// `EventSubscription` (with `epoch`, which resuming one needs),
/// `CommandSubmission`'s `submitCommand`, `CommandBatchSubmission`'s
/// `submitCommands` and `PrivateFieldGrantManagement`. Every other root
/// field is `@inaccessible`.
pub fn is_published_root_field(name: &str) -> bool {
    crate::root_fields::tier_of(name) == Some(RootFieldTier::Read)
}

/// The field a projection entity is keyed by: the instance key, as
/// `projection(key:)` takes it. Named so a state field is unlikely to
/// share it; one that does is left out of the type (see
/// `projection_types`).
pub const PROJECTION_KEY_FIELD: &str = "projectionKey";

/// The types no published root field reaches, by name, in a schema whose
/// root fields are flagged by [`is_published_root_field`] - given that
/// schema's SDL (without federation, so `Subscription` is in it) and its
/// naming. Composition refuses an `@inaccessible` type a published field
/// reaches, so this is computed rather than listed.
pub fn unreachable_from_published(sdl: &str, naming: &Naming) -> Result<HashSet<String>, String> {
    unreachable_from(sdl, naming, is_published_root_field)
}

/// The types no root field `admitted` accepts reaches, by name, given a
/// schema's SDL (without federation, so `Subscription` is in it) and its
/// naming. `admitted` is asked about each root field of
/// [`crate::root_fields::ROOT_FIELD_TIERS`] by its name before the prefix;
/// a root field that table doesn't list is never admitted. Both the types a federated schema marks `@inaccessible`
/// ([`unreachable_from_published`]) and those a caller's own schema leaves
/// out (docs/architecture.md §265) are worked out with it.
pub fn unreachable_from(
    sdl: &str,
    naming: &Naming,
    admitted: impl Fn(&str) -> bool,
) -> Result<HashSet<String>, String> {
    let document: ServiceDocument =
        async_graphql::parser::parse_schema(sdl).map_err(|e| e.to_string())?;
    let mut types: HashMap<String, &TypeKind> = HashMap::new();
    for definition in &document.definitions {
        if let TypeSystemDefinition::Type(ty) = definition {
            types.insert(ty.node.name.node.to_string(), &ty.node.kind);
        }
    }
    // Every object an interface-typed field can return, by interface.
    let mut implementers: HashMap<String, Vec<String>> = HashMap::new();
    for (name, kind) in &types {
        if let TypeKind::Object(object) = kind {
            for interface in &object.implements {
                implementers
                    .entry(interface.node.to_string())
                    .or_default()
                    .push(name.clone());
            }
        }
    }
    let published: HashSet<String> = crate::root_fields::ROOT_FIELD_TIERS
        .iter()
        .map(|(name, _)| *name)
        .filter(|name| admitted(name))
        .map(|name| naming.root(name))
        .collect();

    let mut reached: HashSet<String> = HashSet::new();
    let mut pending: Vec<String> = Vec::new();
    for root in ["Query", "Mutation", "Subscription"] {
        reached.insert(root.to_string());
        if let Some(TypeKind::Object(object)) = types.get(root) {
            for field in &object.fields {
                if published.contains(field.node.name.node.as_str()) {
                    pending.push(base_name(&field.node.ty.node.base));
                    pending.extend(
                        field
                            .node
                            .arguments
                            .iter()
                            .map(|arg| base_name(&arg.node.ty.node.base)),
                    );
                }
            }
        }
    }
    while let Some(name) = pending.pop() {
        if !reached.insert(name.clone()) {
            continue;
        }
        match types.get(&name) {
            Some(TypeKind::Object(object)) => {
                for field in &object.fields {
                    pending.push(base_name(&field.node.ty.node.base));
                    pending.extend(
                        field
                            .node
                            .arguments
                            .iter()
                            .map(|arg| base_name(&arg.node.ty.node.base)),
                    );
                }
            }
            Some(TypeKind::Interface(interface)) => {
                for field in &interface.fields {
                    pending.push(base_name(&field.node.ty.node.base));
                    pending.extend(
                        field
                            .node
                            .arguments
                            .iter()
                            .map(|arg| base_name(&arg.node.ty.node.base)),
                    );
                }
                pending.extend(implementers.get(&name).into_iter().flatten().cloned());
            }
            Some(TypeKind::Union(union)) => {
                pending.extend(union.members.iter().map(|m| m.node.to_string()));
            }
            Some(TypeKind::InputObject(input)) => {
                pending.extend(input.fields.iter().map(|f| base_name(&f.node.ty.node.base)));
            }
            _ => {}
        }
    }
    Ok(types
        .keys()
        .filter(|name| !reached.contains(*name) && !name.starts_with('_'))
        .cloned()
        .collect())
}

fn base_name(base: &BaseType) -> String {
    match base {
        BaseType::Named(name) => name.to_string(),
        BaseType::List(inner) => base_name(&inner.base),
    }
}

/// `ty` marked `@inaccessible` when its name is in `hidden`.
pub fn hide_if(ty: Type, hidden: &HashSet<String>) -> Type {
    match ty {
        Type::Object(o) if hidden.contains(o.type_name()) => Type::Object(o.inaccessible()),
        Type::Enum(e) if hidden.contains(e.type_name()) => Type::Enum(e.inaccessible()),
        Type::InputObject(i) if hidden.contains(i.type_name()) => {
            Type::InputObject(i.inaccessible())
        }
        Type::Union(u) if hidden.contains(u.type_name()) => Type::Union(u.inaccessible()),
        other => other,
    }
}

/// The description a router composes: `schema`'s federation SDL, plus its
/// `Subscription` type. async-graphql leaves the subscription type out of
/// a dynamic schema's federation SDL (it has no switch for it, unlike a
/// static schema's `enable_subscription_in_federation`), which would
/// leave a router unable to route `allEvents`, `eventsByType` or
/// `projectionUpdates` here; it's copied over from the plain SDL.
pub fn published_sdl(schema: &Schema) -> String {
    let mut sdl = schema.sdl_with_options(
        async_graphql::SDLExportOptions::new()
            .federation()
            .compose_directive(),
    );
    let plain = schema.sdl();
    if let Some(subscription) = type_block(&plain, "Subscription") {
        sdl.push('\n');
        sdl.push_str(subscription);
        sdl.push('\n');
    }
    sdl
}

/// The text of `type {name} { ... }` in an SDL async-graphql exported,
/// which puts each type's closing brace alone at the start of a line.
/// The SDL is parsed first so a raw-text search can't be fooled by
/// attacker-chosen text at column 0 (e.g. an enum value containing
/// newlines, written unquoted by async-graphql's SDL exporter) that
/// creates a fake `type {name} { ... }` block before the real one - a
/// corrupted SDL fails to parse, so no block is copied into the published
/// federation SDL.
fn type_block<'a>(sdl: &'a str, name: &str) -> Option<&'a str> {
    let document: ServiceDocument = async_graphql::parser::parse_schema(sdl).ok()?;
    if !document
        .definitions
        .iter()
        .any(|def| matches!(def, TypeSystemDefinition::Type(ty) if ty.node.name.node == name))
    {
        return None;
    }
    let header = format!("type {name} {{\n");
    let start = if sdl.starts_with(&header) {
        0
    } else {
        sdl.find(&format!("\n{header}"))? + 1
    };
    let rest = sdl.get(start..)?;
    let end = rest.find("\n}\n")? + 2;
    rest.get(..end)
}

/// Whether `query` asks for nothing but `_service` (and `__typename`):
/// the request a router or `rover subgraph introspect` sends for the
/// description, answered from [`service_schema`] instead of the caller's
/// own schema.
pub fn is_service_request(query: &str, operation_name: Option<&str>) -> bool {
    let Ok(document): Result<ExecutableDocument, _> = async_graphql::parser::parse_query(query)
    else {
        return false;
    };
    if !document.fragments.is_empty() {
        return false;
    }
    let operation = match &document.operations {
        DocumentOperations::Single(operation) => operation,
        DocumentOperations::Multiple(operations) => {
            match operation_name.and_then(|name| operations.get(name)) {
                Some(operation) => operation,
                None if operations.len() == 1 => match operations.values().next() {
                    Some(operation) => operation,
                    None => return false,
                },
                None => return false,
            }
        }
    };
    if operation.node.ty != async_graphql::parser::types::OperationType::Query {
        return false;
    }
    let items = &operation.node.selection_set.node.items;
    items
        .iter()
        .any(|item| matches!(&item.node, Selection::Field(f) if f.node.name.node == "_service"))
        && items.iter().all(|item| {
            matches!(&item.node, Selection::Field(f)
                if f.node.name.node == "_service" || f.node.name.node == "__typename")
        })
}

/// How deep, and how many fields, a `_service` request may select: enough
/// for `{ _service { sdl __typename } __typename }`. Anyone may send one,
/// credential or not, and each `sdl` it selects is a copy of the whole
/// description, so aliasing it many times over in one request is refused
/// rather than answered (docs/architecture.md §72).
const SERVICE_MAX_DEPTH: usize = 3;
const SERVICE_MAX_COMPLEXITY: usize = 4;

/// A schema of one field, `_service { sdl }`, answering with `sdl` - so a
/// `_service` request gets the published description whoever sends it,
/// with the caller's aliases, `__typename` and variables handled by
/// ordinary execution, within a depth of 3 and a complexity of 4.
pub fn service_schema(sdl: std::sync::Arc<String>) -> Schema {
    let service =
        Object::new("_Service").field(Field::new("sdl", TypeRef::named(TypeRef::STRING), |ctx| {
            FieldFuture::new(async move {
                let sdl = ctx
                    .parent_value
                    .try_downcast_ref::<std::sync::Arc<String>>()?;
                Ok(Some(FieldValue::value(sdl.as_str())))
            })
        }));
    let query = Object::new("Query").field(Field::new(
        "_service",
        TypeRef::named_nn("_Service"),
        move |_| {
            let sdl = sdl.clone();
            FieldFuture::new(async move { Ok(Some(FieldValue::owned_any(sdl))) })
        },
    ));
    Schema::build("Query", None, None)
        .register(service)
        .register(query)
        .limit_depth(SERVICE_MAX_DEPTH)
        .limit_complexity(SERVICE_MAX_COMPLEXITY)
        .extension(crate::limits::ExpensiveFieldBudget::new(
            0,
            &crate::naming::Naming::default(),
        ))
        .finish()
        .expect("a fixed two-type schema")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_service_schema_answers_once_and_refuses_many_copies() {
        let schema = service_schema(std::sync::Arc::new("type Query { a: Int }".to_string()));
        let response = schema
            .execute("query SubgraphIntrospectQuery { _service { sdl __typename } __typename }")
            .await;
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        assert_eq!(
            response.data,
            async_graphql::value!({
                "_service": { "sdl": "type Query { a: Int }", "__typename": "_Service" },
                "__typename": "Query",
            })
        );
        let aliased = (0..10)
            .map(|i| format!("a{i}: sdl"))
            .collect::<Vec<_>>()
            .join(" ");
        let response = schema
            .execute(format!("{{ _service {{ {aliased} }} }}"))
            .await;
        assert!(
            !response.errors.is_empty(),
            "aliasing sdl ten times must be refused"
        );
        assert_eq!(response.data, async_graphql::Value::Null);
    }

    #[test]
    fn a_service_request_is_only_service_and_typename() {
        assert!(is_service_request("{ _service { sdl } }", None));
        assert!(is_service_request(
            "query SubgraphIntrospectQuery { _service { sdl } __typename }",
            None
        ));
        assert!(is_service_request("{ s: _service { sdl } }", None));
        assert!(!is_service_request("{ _service { sdl } epoch }", None));
        assert!(!is_service_request("{ epoch }", None));
        assert!(!is_service_request(
            "{ ...F } fragment F on Query { _service { sdl } }",
            None
        ));
        assert!(!is_service_request("mutation { _service { sdl } }", None));
        assert!(!is_service_request("not graphql", None));
        assert!(is_service_request(
            "query A { epoch } query B { _service { sdl } }",
            Some("B")
        ));
        assert!(!is_service_request(
            "query A { epoch } query B { _service { sdl } }",
            None
        ));
    }

    #[test]
    fn type_block_finds_a_whole_type() {
        let sdl =
            "type Query {\n\ta: Int\n}\n\ntype Subscription {\n\tb: Int\n\tc: Int\n}\n\nscalar X\n";
        assert_eq!(
            type_block(sdl, "Subscription"),
            Some("type Subscription {\n\tb: Int\n\tc: Int\n}")
        );
        assert_eq!(type_block(sdl, "Query"), Some("type Query {\n\ta: Int\n}"));
        assert_eq!(type_block(sdl, "Mutation"), None);
    }

    #[test]
    fn type_block_rejects_sdl_corrupted_by_an_injected_enum_value() {
        // The SDL that async-graphql would export if an enum value
        // containing newlines were registered unvalidated: the injected
        // `type Subscription { ... }` appears at column 0 inside the enum
        // block, before the real `type Subscription { ... }`. The
        // corrupted SDL fails to parse, so `type_block` returns None
        // instead of copying the injected block into the published SDL.
        let corrupted = "\
enum Ledgerpoisonctx_state_status {
\tACTIVE
\tA
type Subscription {
\tb: Int
}
B
}

type Subscription {
\tb: Int!
}
";
        assert_eq!(
            type_block(corrupted, "Subscription"),
            None,
            "type_block must not extract a block from SDL corrupted by injection"
        );
    }

    #[test]
    fn type_block_rejects_unparseable_sdl() {
        assert_eq!(type_block("not valid sdl {{{}}}", "Subscription"), None);
        assert_eq!(type_block("", "Subscription"), None);
    }

    #[test]
    fn unreachable_types_are_those_only_admin_fields_reach() {
        let naming = Naming::new("ledger").unwrap();
        let sdl = r#"
            type Query {
                ledgerEpoch: String!
                ledgerProjectionSchema(name: String!): LedgerProjection
                ledgerBoundedContexts: [LedgerBoundedContext!]!
            }
            type Mutation {
                ledgerCreateRole(input: LedgerRoleInput!): LedgerRole!
            }
            type LedgerProjection { name: String! rebuild: LedgerRebuild }
            type LedgerRebuild { status: LedgerRebuildStatus! }
            enum LedgerRebuildStatus { PENDING }
            type LedgerBoundedContext { name: String! creator: LedgerRole }
            type LedgerRole { id: ID! }
            input LedgerRoleInput { name: String! }
        "#;
        let hidden = unreachable_from_published(sdl, &naming).unwrap();
        let mut hidden: Vec<_> = hidden.into_iter().collect();
        hidden.sort();
        assert_eq!(
            hidden,
            ["LedgerBoundedContext", "LedgerRole", "LedgerRoleInput"]
        );
    }

    #[test]
    fn an_interface_reaches_its_implementers_and_its_arguments() {
        let naming = Naming::default();
        let sdl = r#"
            type Query {
                epoch: String!
                projectionSchema: Shape
                queryEvents: [Admin!]!
            }
            interface Shape { area(unit: Unit): Int }
            type Square implements Shape { area(unit: Unit): Int }
            type Circle implements Shape { area(unit: Unit): Int }
            enum Unit { CM }
            type Admin { id: ID! }
        "#;
        let mut hidden: Vec<_> = unreachable_from_published(sdl, &naming)
            .unwrap()
            .into_iter()
            .collect();
        hidden.sort();
        assert_eq!(hidden, ["Admin"]);
    }
}
