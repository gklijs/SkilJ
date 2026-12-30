//! What [`SkiljBuilder::build`] refuses about a configuration without
//! reading the database, and [`SkiljBuilder::doctor`] reports
//! (docs/architecture.md §259).

use super::*;

/// Upper bound on `SkiljBuilder::projection_query_wait_timeout`, matching
/// `GraphqlLimits::validate`'s 1-day bound on websocket ping intervals.
const MAX_PROJECTION_QUERY_WAIT_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(24 * 60 * 60);

impl SkiljBuilder {
    /// Every refusal of this configuration that needs no database, in the
    /// order [`validate`](Self::validate) checks them; the blob field
    /// declarations only with `blob_fields` (docs/architecture.md §259).
    pub(crate) fn refusals(&self, blob_fields: bool) -> Vec<ConfigRefusal> {
        let mut refusals = Vec::new();
        // docs/architecture.md §186: the cross-instance listener keeps one
        // connection for good, so a pool of one serves nothing else.
        if let Some(options) = &self.pool_options {
            let max_connections = options.get_max_connections();
            if max_connections < MIN_POOL_CONNECTIONS {
                refusals.push(ConfigRefusal::new(skilj_core::Error::Configuration {
                    code: "invalid_pool_size",
                    message: format!(
                        "max_connections is {max_connections}, at least \
                         {MIN_POOL_CONNECTIONS} needed: the cross-instance listener \
                         keeps one connection for the process's lifetime"
                    ),
                }));
            }
        }
        // docs/architecture.md §198.
        refusals.extend(validate_consistency_queries(
            &self.command_types,
            &self.event_types,
            &self.snapshots,
        ));
        refusals.extend(validate_retractions(&self.event_types, &self.command_types));
        // docs/architecture.md §209.
        if !self.previous_blind_index_keys.is_empty() && self.blind_index_key.is_none() {
            refusals.push(ConfigRefusal::new(skilj_core::Error::Configuration {
                code: "blind_index_key_missing",
                message: "previous_blind_index_keys is configured without a blind_index_key to \
                          rotate to"
                    .into(),
            }));
        }
        // docs/architecture.md §230.
        refusals.extend(
            self.master_key_rotation
                .validate()
                .into_iter()
                .map(ConfigRefusal::new),
        );
        if self.legacy_encryption_master_key.is_some() && self.key_service.is_none() {
            refusals.push(ConfigRefusal::new(skilj_core::Error::Configuration {
                code: "invalid_master_key_configuration",
                message: "legacy_encryption_master_key is configured without a key_provider to \
                          rewrap its data keys with"
                    .into(),
            }));
        }
        // docs/architecture.md §205.
        refusals.extend(validate_blind_tags(
            &self.blind_tags,
            self.blind_index_key.is_some(),
            &self.event_types,
            &self.command_types,
            &self.snapshots,
        ));
        // docs/architecture.md §263: a marked command type that can't be a
        // tool, and an agent endpoint URL agents can't be sent to.
        refusals.extend(agent_tool_refusals(&self.command_types));
        #[cfg(feature = "mcp")]
        refusals.extend(agent_endpoint_url_refusals(
            self.agent_endpoint_url.as_deref(),
            self.identity_provider.is_some(),
        ));
        // docs/architecture.md §136, §290.
        if let Err(message) = self.graphql_limits.validate() {
            refusals.push(ConfigRefusal::new(skilj_core::Error::Configuration {
                code: "invalid_graphql_limits",
                message,
            }));
        }
        if self.projection_query_wait_timeout > MAX_PROJECTION_QUERY_WAIT_TIMEOUT {
            refusals.push(ConfigRefusal::new(skilj_core::Error::Configuration {
                code: "invalid_graphql_limits",
                message: "projection_query_wait_timeout must not exceed 1 day (86400s)".into(),
            }));
        }
        // Probe order (docs/architecture.md §292):
        // 1. Sorted event types with `system_triggered_allowed() == true`
        //    (checked even when schedule/policy refusals are also present, so
        //    every problem is reported in a single run).
        // 2. Sorted projections' serialized `State::default()`.
        // 3. Sorted snapshots' serialized `State::default()`.
        refusals.extend(validate_scheduled_payloads(&self.event_types));
        refusals.extend(validate_default_states(&self.projections, &self.snapshots));
        // docs/architecture.md §239.
        if blob_fields {
            for ((bc, name), t) in &self.event_types {
                for (error, fields) in skilj_core::blob::blob_field_problems(
                    Some(&t.schema),
                    &t.blob_fields,
                    &t.sensitive_fields,
                ) {
                    refusals.push(ConfigRefusal {
                        fields,
                        ..ConfigRefusal::at(
                            invalid_blob_declaration("event type", bc, name, error),
                            bc,
                            "event_type",
                            name,
                        )
                    });
                }
            }
            for ((bc, name), t) in &self.command_types {
                for (error, fields) in skilj_core::blob::blob_field_problems(
                    Some(&t.schema),
                    &t.blob_fields,
                    &t.sensitive_fields,
                ) {
                    refusals.push(ConfigRefusal {
                        fields,
                        ..ConfigRefusal::at(
                            invalid_blob_declaration("command type", bc, name, error),
                            bc,
                            "command_type",
                            name,
                        )
                    });
                }
            }
        }
        refusals
    }

    /// The refusals of [`refusals`](Self::refusals) about one declaration,
    /// for the one another Rust type displaced under its name: what
    /// `build()` would refuse once the collision is fixed by keeping it
    /// (docs/architecture.md §259).
    pub(crate) fn displaced_refusals(&self, displaced: &Displaced) -> Vec<ConfigRefusal> {
        let key = (displaced.bounded_context.clone(), displaced.name.clone());
        let mut refusals = Vec::new();
        match &displaced.declaration {
            DisplacedDeclaration::EventType(registered) => {
                refusals.extend(event_retraction_refusals(
                    [(&key, registered)],
                    &self.event_types,
                ));
                refusals.extend(blind_mapping_refusals(
                    &self.blind_tags,
                    [(&key.0, &key.1, "event_type", &registered.tag_mappings)],
                ));
            }
            DisplacedDeclaration::CommandType(registered) => {
                refusals.extend(consistency_query_refusals(
                    [(&key, registered)],
                    &self.event_types,
                    &self.snapshots,
                ));
                refusals.extend(command_retraction_refusals(
                    [(&key, registered)],
                    &self.event_types,
                ));
                refusals.extend(blind_mapping_refusals(
                    &self.blind_tags,
                    [(&key.0, &key.1, "command_type", &registered.tag_mappings)],
                ));
            }
            DisplacedDeclaration::Projection(_) | DisplacedDeclaration::Other => {}
        }
        refusals
    }
}

/// One refusal of a builder's configuration, and what it is about:
/// [`SkiljBuilder::build`] and [`SkiljBuilder::preflight`] return the first,
/// [`SkiljBuilder::doctor`] reports each (docs/architecture.md §259).
pub(crate) struct ConfigRefusal {
    pub(crate) error: skilj_core::Error,
    pub(crate) bounded_context: Option<String>,
    /// `event_type`, `command_type`, `projection`, `snapshot` or
    /// `blind_tag`.
    pub(crate) kind: Option<&'static str>,
    pub(crate) name: Option<String>,
    pub(crate) fields: Vec<String>,
}

impl ConfigRefusal {
    /// About the configuration as a whole.
    fn new(error: skilj_core::Error) -> Self {
        Self {
            error,
            bounded_context: None,
            kind: None,
            name: None,
            fields: Vec::new(),
        }
    }

    /// About one registration.
    fn at(error: skilj_core::Error, bounded_context: &str, kind: &'static str, name: &str) -> Self {
        Self {
            error,
            bounded_context: Some(bounded_context.to_string()),
            kind: Some(kind),
            name: Some(name.to_string()),
            fields: Vec::new(),
        }
    }
}

/// A refusal for each command type marked `agent_callable` that can't be
/// an agent tool (docs/architecture.md §263).
pub(crate) fn agent_tool_refusals(
    command_types: &HashMap<(String, String), RegisteredCommandType>,
) -> Vec<ConfigRefusal> {
    crate::agent::agent_tools(command_types)
        .1
        .into_iter()
        .map(|refused| {
            let (bc, name) = (&refused.bounded_context, &refused.name);
            ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "agent_tool_refused",
                    message: format!(
                        "command type {name:?} in bounded context {bc:?} is marked \
                         agent_callable but can't be an agent tool (tool name {:?}): {}",
                        refused.tool_name, refused.refusal
                    ),
                },
                bc,
                "command_type",
                name,
            )
        })
        .collect()
}

/// What `build()` refuses about `agent_endpoint_url` (docs/architecture.md
/// §263): a URL agents can't be sent to as the protected resource, or one
/// set without an identity provider to name as its authorization server.
#[cfg(feature = "mcp")]
pub(crate) fn agent_endpoint_url_refusals(
    url: Option<&str>,
    has_identity_provider: bool,
) -> Vec<ConfigRefusal> {
    let Some(url) = url else {
        return Vec::new();
    };
    let mut refusals = Vec::new();
    if let Err(reason) = crate::agent::check_endpoint_url(url) {
        refusals.push(ConfigRefusal::new(skilj_core::Error::Configuration {
            code: "agent_endpoint_url_invalid",
            message: format!("agent_endpoint_url {url:?} {reason}"),
        }));
    }
    if !has_identity_provider {
        refusals.push(ConfigRefusal::new(skilj_core::Error::Configuration {
            code: "agent_endpoint_needs_identity_provider",
            message: "agent_endpoint_url is set without an identity_provider: the \
                      protected-resource metadata names the identity provider's issuer as \
                      the authorization server"
                .into(),
        }));
    }
    refusals
}

/// Says which type a refused blob field declaration belongs to.
pub(crate) fn invalid_blob_declaration(
    kind: &str,
    bounded_context: &str,
    name: &str,
    error: skilj_core::Error,
) -> skilj_core::Error {
    use skilj_core::error::SkiljRejection;
    skilj_core::event_store::Error::InvalidBlobField(format!(
        "{kind} {name:?} in bounded context {bounded_context:?}: {}",
        error.message()
    ))
    .into()
}

/// What `build()` refuses about blind tags (docs/architecture.md §205): a
/// declared `BlindTag` without a `blind_index_key`; a type mapping a key
/// blind that no `BlindTag` declares in its bounded context, or mapping a
/// declared key plainly; for a `BlindErasure::WithSubject` tag, a type
/// mapping it without also mapping its `subject_tag` plainly, a
/// `subject_tag` that is itself blind, or a snapshot keyed by it, whose
/// rows would keep the hash.
fn validate_blind_tags(
    blind_tags: &HashMap<(String, String), RegisteredBlindTag>,
    has_key: bool,
    event_types: &HashMap<(String, String), RegisteredEventType>,
    command_types: &HashMap<(String, String), RegisteredCommandType>,
    snapshots: &HashMap<(String, String), RegisteredSnapshot>,
) -> Vec<ConfigRefusal> {
    let mut refusals = Vec::new();
    if !blind_tags.is_empty() && !has_key {
        refusals.push(ConfigRefusal::new(skilj_core::Error::Configuration {
            code: "blind_index_key_missing",
            message: "a BlindTag is declared, but no blind_index_key is configured \
                      (SkiljBuilder::blind_index_key)"
                .into(),
        }));
    }
    let types = event_types
        .iter()
        .map(|((bc, name), t)| (bc, name, "event_type", &t.tag_mappings))
        .chain(
            command_types
                .iter()
                .map(|((bc, name), t)| (bc, name, "command_type", &t.tag_mappings)),
        );
    let mut types: Vec<_> = types.collect();
    types.sort_by_key(|(bc, name, kind, _)| (bc.as_str(), name.as_str(), *kind));
    refusals.extend(blind_mapping_refusals(blind_tags, types));
    let mut declared: Vec<_> = blind_tags.iter().collect();
    declared.sort_by_key(|(key, _)| *key);
    for ((bc, tag_key), blind_tag) in declared {
        let skilj_core::blind::Erasure::WithSubject { subject_tag, .. } = &blind_tag.erasure else {
            continue;
        };
        if blind_tags.contains_key(&(bc.clone(), subject_tag.clone())) {
            refusals.push(ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "blind_subject_tag_is_blind",
                    message: format!(
                        "blind tag {tag_key} in bounded context {bc}: its subject_tag \
                         {subject_tag} is itself blind"
                    ),
                },
                bc,
                "blind_tag",
                tag_key,
            ));
        }
        let mut keyed: Vec<_> = snapshots
            .iter()
            .filter(|((sbc, _), s)| sbc == bc && s.tag_key == tag_key)
            .map(|((_, snapshot), _)| snapshot)
            .collect();
        keyed.sort();
        for snapshot in keyed {
            refusals.push(ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "blind_snapshot_conflict",
                    message: format!(
                        "snapshot {snapshot} in bounded context {bc} is keyed by blind tag \
                         {tag_key}, which is erased with its subject: the snapshot's rows would \
                         keep the hash"
                    ),
                },
                bc,
                "snapshot",
                snapshot,
            ));
        }
    }
    refusals
}

/// [`validate_blind_tags`]'s refusals of the tag mappings of `types`
/// (bounded context, name, kind, tag mappings), in their order: also for a
/// declaration another Rust type displaced (docs/architecture.md §259).
fn blind_mapping_refusals<'a>(
    blind_tags: &HashMap<(String, String), RegisteredBlindTag>,
    types: impl IntoIterator<
        Item = (
            &'a String,
            &'a String,
            &'static str,
            &'a Vec<skilj_core::shared::TagMapping>,
        ),
    >,
) -> Vec<ConfigRefusal> {
    let mut refusals = Vec::new();
    for (bc, name, kind, tag_mappings) in types {
        let mut refuse = |code: &'static str, why: String, key: &str| {
            refusals.push(ConfigRefusal {
                fields: vec![key.to_string()],
                ..ConfigRefusal::at(
                    skilj_core::Error::Configuration {
                        code,
                        message: format!("type {name} in bounded context {bc}: {why}"),
                    },
                    bc,
                    kind,
                    name,
                )
            })
        };
        for mapping in tag_mappings {
            let declared = blind_tags.get(&(bc.clone(), mapping.key.clone()));
            match (mapping.blind, declared) {
                (true, None) => refuse(
                    "blind_tag_not_declared",
                    format!(
                        "tag key {} is mapped blind, but no BlindTag declares it",
                        mapping.key
                    ),
                    &mapping.key,
                ),
                (false, Some(_)) => refuse(
                    "blind_tag_mismatch",
                    format!(
                        "tag key {} is a BlindTag; map it with TagMapping::blind",
                        mapping.key
                    ),
                    &mapping.key,
                ),
                (true, Some(declared)) => {
                    if let skilj_core::blind::Erasure::WithSubject { subject_tag, .. } =
                        &declared.erasure
                    {
                        if !tag_mappings
                            .iter()
                            .any(|m| &m.key == subject_tag && !m.blind)
                        {
                            refuse(
                                "blind_subject_tag_missing",
                                format!(
                                    "tag key {} is erased with its subject, so the type must \
                                     also map its subject_tag {subject_tag} plainly",
                                    mapping.key
                                ),
                                &mapping.key,
                            );
                        }
                    }
                }
                (false, None) => {}
            }
        }
    }
    refusals
}

/// Refuses what retractions can't work with (docs/architecture.md §235): an
/// unowned [`EventRetracted`](skilj_core::retraction::EventRetracted) next to
/// owner-scoped event types, since an event type with no owner key is visible to
/// every scoped reader and a retraction carries the tags of what it retracts; and
/// a command type using `snapshot()`, whose decider folds the events past the
/// stored row itself. The same for doubts (§236): the owner rule, and a fold
/// past the stored row that would meet one.
fn validate_retractions(
    event_types: &HashMap<(String, String), RegisteredEventType>,
    command_types: &HashMap<(String, String), RegisteredCommandType>,
) -> Vec<ConfigRefusal> {
    let mut commands: Vec<_> = command_types.iter().collect();
    commands.sort_by_key(|(key, _)| *key);
    let mut refusals = command_retraction_refusals(commands, event_types);
    let mut names: Vec<_> = event_types.iter().collect();
    names.sort_by_key(|(key, _)| *key);
    refusals.extend(event_retraction_refusals(names, event_types));
    refusals
}

/// [`validate_retractions`]'s refusals of `commands`, in their order.
fn command_retraction_refusals<'a>(
    commands: impl IntoIterator<Item = (&'a (String, String), &'a RegisteredCommandType)>,
    event_types: &HashMap<(String, String), RegisteredEventType>,
) -> Vec<ConfigRefusal> {
    let mut refusals = Vec::new();
    for (key, registered) in commands {
        let (bounded_context, name) = key;
        let retractions = (
            bounded_context.clone(),
            skilj_core::retraction::RETRACTED_EVENT_TYPE.to_string(),
        );
        if registered.snapshot_name.is_some() && event_types.contains_key(&retractions) {
            refusals.push(ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "retraction_conflict",
                    message: format!(
                        "command type {name} in bounded context {bounded_context}: snapshot() \
                         folds the events since the stored row itself, which can't take a \
                         retracted event out of it; read the state with a \
                         QueryItemMapping::snapshot item instead"
                    ),
                },
                bounded_context,
                "command_type",
                name,
            ));
        }
        let doubts = (
            bounded_context.clone(),
            skilj_core::retraction::DOUBTED_EVENT_TYPE.to_string(),
        );
        if registered.snapshot_name.is_some() && event_types.contains_key(&doubts) {
            refusals.push(ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "retraction_conflict",
                    message: format!(
                        "command type {name} in bounded context {bounded_context}: snapshot() \
                         folds the events since the stored row itself, which include doubts, \
                         its event type doesn't convert; read the state with a \
                         QueryItemMapping::snapshot item instead"
                    ),
                },
                bounded_context,
                "command_type",
                name,
            ));
        }
    }
    refusals
}

/// [`validate_retractions`]'s refusals of `declared`, in their order,
/// against the built-in event types among `event_types`.
fn event_retraction_refusals<'a>(
    declared: impl IntoIterator<Item = (&'a (String, String), &'a RegisteredEventType)>,
    event_types: &HashMap<(String, String), RegisteredEventType>,
) -> Vec<ConfigRefusal> {
    let mut refusals = Vec::new();
    for (key, registered) in declared {
        let (bounded_context, name) = key;
        if registered.owner_tag_key.is_none() {
            continue;
        }
        let unowned = |built_in: &str| {
            event_types
                .get(&(bounded_context.clone(), built_in.to_string()))
                .is_some_and(|registered| registered.owner_tag_key.is_none())
        };
        if unowned(skilj_core::retraction::RETRACTED_EVENT_TYPE) {
            refusals.push(ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "retraction_conflict",
                    message: format!(
                        "bounded context {bounded_context}: event type {name} is scoped by an \
                         owner tag, so its retractions must be too; use retractions_owned_by \
                         instead of retractions"
                    ),
                },
                bounded_context,
                "event_type",
                skilj_core::retraction::RETRACTED_EVENT_TYPE,
            ));
        }
        if skilj_core::retraction::DOUBT_EVENT_TYPES
            .iter()
            .any(|built_in| unowned(built_in))
        {
            refusals.push(ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "retraction_conflict",
                    message: format!(
                        "bounded context {bounded_context}: event type {name} is scoped by an \
                         owner tag, so its doubts must be too; use doubts_owned_by instead of \
                         doubts"
                    ),
                },
                bounded_context,
                "event_type",
                skilj_core::retraction::DOUBTED_EVENT_TYPE,
            ));
        }
    }
    refusals
}

/// What `build()` refuses in a command type's `consistency_query()`
/// (docs/architecture.md §198): an event type its bounded context doesn't
/// register in this builder, a tag mapping that isn't one of its own
/// `tag_mappings()`, an item with neither types nor tags next to other
/// items or with `latest` (alone, it is `QueryItemMapping::nothing()`: no
/// history, §201), an item keeping the last 0 matches, a snapshot item
/// (§202) naming a snapshot this builder doesn't register in the bounded
/// context, with other than one tag mapping, of the snapshot's `TAG_KEY`
/// and among the command type's, or with event types or `latest`, and a
/// query together with `snapshot()`, which folds by
/// tag and knows nothing of the query.
fn validate_consistency_queries(
    command_types: &HashMap<(String, String), RegisteredCommandType>,
    event_types: &HashMap<(String, String), RegisteredEventType>,
    snapshots: &HashMap<(String, String), RegisteredSnapshot>,
) -> Vec<ConfigRefusal> {
    let mut commands: Vec<_> = command_types.iter().collect();
    commands.sort_by_key(|(key, _)| *key);
    consistency_query_refusals(commands, event_types, snapshots)
}

/// [`validate_consistency_queries`] for `commands`, in their order: also
/// for a declaration another Rust type displaced (docs/architecture.md
/// §259).
fn consistency_query_refusals<'a>(
    commands: impl IntoIterator<Item = (&'a (String, String), &'a RegisteredCommandType)>,
    event_types: &HashMap<(String, String), RegisteredEventType>,
    snapshots: &HashMap<(String, String), RegisteredSnapshot>,
) -> Vec<ConfigRefusal> {
    let mut refusals = Vec::new();
    for (key, registered) in commands {
        let (bounded_context, name) = key;
        if registered.consistency_query.is_empty() {
            continue;
        }
        let mut refuse = |why: String| {
            refusals.push(ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "invalid_consistency_query",
                    message: format!(
                        "command type {name} in bounded context {bounded_context}: {why}"
                    ),
                },
                bounded_context,
                "command_type",
                name,
            ))
        };
        if registered.snapshot_name.is_some() {
            refuse(
                "declares both consistency_query() and snapshot(); a snapshot folds by \
                 tag and can't stand in for a query"
                    .to_string(),
            );
        }
        for item in &registered.consistency_query {
            if let Some(snapshot) = &item.snapshot {
                let Some(registered_snapshot) =
                    snapshots.get(&(bounded_context.clone(), snapshot.clone()))
                else {
                    refuse(format!(
                        "consistency_query() names snapshot {snapshot}, which isn't registered \
                         in this bounded context"
                    ));
                    continue;
                };
                let [mapping] = item.tag_mappings.as_slice() else {
                    refuse(format!(
                        "a consistency_query() item for snapshot {snapshot} needs exactly one \
                         tag mapping, the value whose state it reads"
                    ));
                    continue;
                };
                if mapping.key != registered_snapshot.tag_key {
                    refuse(format!(
                        "a consistency_query() item for snapshot {snapshot} maps tag {}, but \
                         the snapshot is keyed by {}",
                        mapping.key, registered_snapshot.tag_key
                    ));
                }
                if !item.event_types.is_empty() || item.latest.is_some() {
                    refuse(format!(
                        "a consistency_query() item for snapshot {snapshot} folds every event \
                         carrying its tag, so it takes neither event types nor latest"
                    ));
                }
                if !registered.tag_mappings.contains(mapping) {
                    refuse(format!(
                        "consistency_query() tag {} (field {}) isn't one of its tag_mappings()",
                        mapping.key, mapping.field
                    ));
                }
                continue;
            }
            if item.event_types.is_empty() && item.tag_mappings.is_empty() {
                if registered.consistency_query.len() > 1 {
                    refuse(
                        "a consistency_query() item names neither event types nor tags, so it \
                         matches nothing; QueryItemMapping::nothing() stands alone"
                            .to_string(),
                    );
                }
                if item.latest.is_some() {
                    refuse(
                        "QueryItemMapping::nothing() reads no events, so it can't keep the \
                         latest of them"
                            .to_string(),
                    );
                }
                continue;
            }
            if item.latest == Some(0) {
                refuse(
                    "a consistency_query() item keeps the last 0 matching events; \
                     leave latest unset for every match"
                        .to_string(),
                );
            }
            for event_type in &item.event_types {
                if !event_types.contains_key(&(bounded_context.clone(), event_type.clone())) {
                    refuse(format!(
                        "consistency_query() names event type {event_type}, which isn't \
                         registered in this bounded context"
                    ));
                }
            }
            for mapping in &item.tag_mappings {
                if !registered.tag_mappings.contains(mapping) {
                    refuse(format!(
                        "consistency_query() tag {} (field {}) isn't one of its tag_mappings()",
                        mapping.key, mapping.field
                    ));
                }
            }
        }
    }
    refusals
}

/// Extracts a readable message from a caught panic payload.
fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Probes `T::scheduled_payload()` for every event type with
/// `system_triggered_allowed() == true` in sorted `(bounded_context, name)`
/// order (docs/architecture.md §292).
///
/// This executes user code during `build()` and `doctor`. `catch_unwind`
/// requires unwinding (`panic = "unwind"`); it does not catch aborts under
/// `panic = "abort"`, and the process panic hook still runs before the panic
/// is caught because `std::panic::set_hook` is process-global and racy across
/// threads.
fn validate_scheduled_payloads(
    event_types: &HashMap<(String, String), RegisteredEventType>,
) -> Vec<ConfigRefusal> {
    let mut events: Vec<_> = event_types.iter().collect();
    events.sort_by_key(|(key, _)| *key);
    let mut refusals = Vec::new();
    for ((bc, name), registered) in events {
        if !registered.system_triggered_allowed {
            continue;
        }
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (registered.scheduled_payload)()
        })) {
            let reason = panic_message(payload);
            refusals.push(ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "scheduled_payload_missing",
                    message: format!(
                        "event type {name} in bounded context {bc} allows system-triggered \
                         scheduling, but scheduled_payload() failed: {reason}"
                    ),
                },
                bc,
                "event_type",
                name,
            ));
        }
    }
    refusals
}

/// Reports projections and snapshots whose `State::default()` failed JSON
/// serialization at registration time, in sorted `(bounded_context, name)`
/// order with projections before snapshots (docs/architecture.md §292).
fn validate_default_states(
    projections: &HashMap<(String, String), RegisteredProjection>,
    snapshots: &HashMap<(String, String), RegisteredSnapshot>,
) -> Vec<ConfigRefusal> {
    let mut refusals = Vec::new();
    let mut projs: Vec<_> = projections.iter().collect();
    projs.sort_by_key(|(key, _)| *key);
    for ((bc, name), registered) in projs {
        if let Err(err) = &registered.default_state_json {
            refusals.push(ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "invalid_default_state",
                    message: format!(
                        "projection {name} in bounded context {bc}: default state failed to \
                         serialize: {err}"
                    ),
                },
                bc,
                "projection",
                name,
            ));
        }
    }
    let mut snaps: Vec<_> = snapshots.iter().collect();
    snaps.sort_by_key(|(key, _)| *key);
    for ((bc, name), registered) in snaps {
        if let Err(err) = &registered.default_state_json {
            refusals.push(ConfigRefusal::at(
                skilj_core::Error::Configuration {
                    code: "invalid_default_state",
                    message: format!(
                        "snapshot {name} in bounded context {bc}: default state failed to \
                         serialize: {err}"
                    ),
                },
                bc,
                "snapshot",
                name,
            ));
        }
    }
    refusals
}
