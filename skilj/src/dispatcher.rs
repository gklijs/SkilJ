//! The application's `CommandDispatcher` (moved out of `lib.rs`), and the
//! blind index it hashes with: built in one place each, for `build()`,
//! `Skilj::command_dispatcher`, doctor and the in-process MCP server
//! (docs/architecture.md §205, §259, §262).

use crate::{
    RegisteredBlindTag, RegisteredCommandType, RegisteredSnapshot, SnapshotDispatcherImpl,
};
use skilj_core::encryption::KeyService;
use skilj_core::event_store::Event;
use skilj_core::plugin::CommandDispatcher;
use skilj_core::shared::CommandDecision;
use std::collections::HashMap;
use std::sync::Arc;

/// The blind index `key` keys `blind_tags` with, reading the stored tags of
/// an older key with `previous` and a tenant's through `template_cache`;
/// with no key, the empty index, which hashes nothing and has no
/// fingerprint. What startup, preflight, doctor and the MCP server each
/// hash and check with.
pub(crate) fn blind_index(
    key: Option<&skilj_core::blind::BlindIndexKey>,
    blind_tags: &HashMap<(String, String), RegisteredBlindTag>,
    previous: &[skilj_core::blind::BlindIndexKey],
    template_cache: &skilj_core::template_cache::TemplateCache,
) -> skilj_core::blind::BlindIndex {
    match key {
        Some(key) => skilj_core::blind::BlindIndex::new(
            key.clone(),
            blind_tags
                .iter()
                .map(|((bc, tag_key), b)| (bc.clone(), tag_key.clone(), b.normalize)),
        )
        .with_previous_keys(previous.iter().cloned())
        .with_templates(template_cache.clone()),
        None => skilj_core::blind::BlindIndex::default(),
    }
}

/// `CommandDispatcher`'s own implementer - a thin wrapper around the
/// registry `Skilj` holds, kept as its own type rather than implementing
/// the trait on `Skilj` directly so `rest_router()` can produce an
/// `Arc<dyn CommandDispatcher>` cheaply (cloning the `Arc<HashMap<...>>`
/// alone) without requiring an `Arc<Skilj>`.
pub(crate) struct Dispatcher {
    key_service: Option<KeyService>,
    command_types: Arc<HashMap<(String, String), RegisteredCommandType>>,
    template_cache: skilj_core::template_cache::TemplateCache,
    /// What a command type's snapshot items fold with
    /// (docs/architecture.md §202).
    snapshots: SnapshotDispatcherImpl,
    /// What blind tags are hashed with (docs/architecture.md §205).
    blind_index: skilj_core::blind::BlindIndex,
}

impl Dispatcher {
    /// The dispatcher over `command_types` and `snapshots`, hashing blind
    /// tags with `blind_index` and decrypting a history with `key_service`
    /// - `None` for the MCP server, which never decrypts.
    pub(crate) fn new(
        command_types: Arc<HashMap<(String, String), RegisteredCommandType>>,
        snapshots: Arc<HashMap<(String, String), RegisteredSnapshot>>,
        blind_index: skilj_core::blind::BlindIndex,
        template_cache: skilj_core::template_cache::TemplateCache,
        key_service: Option<KeyService>,
    ) -> Self {
        Self {
            key_service,
            command_types,
            snapshots: SnapshotDispatcherImpl {
                snapshots,
                template_cache: template_cache.clone(),
            },
            template_cache,
            blind_index,
        }
    }

    /// What a command type's snapshot items fold with. Only the MCP
    /// server's reads ask for it.
    #[cfg(feature = "mcp")]
    pub(crate) fn snapshot_dispatcher(&self) -> &SnapshotDispatcherImpl {
        &self.snapshots
    }
}

impl CommandDispatcher for Dispatcher {
    fn key_service(&self) -> Option<&KeyService> {
        self.key_service.as_ref()
    }

    fn blind_index(&self) -> skilj_core::blind::BlindIndex {
        self.blind_index.clone()
    }

    fn dispatch(
        &self,
        bounded_context: &str,
        command_type: &str,
        payload: &str,
        matching_events: &[Event],
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        let bounded_context = self
            .template_cache
            .effective_bounded_context(bounded_context);
        let registered = self
            .command_types
            .get(&(bounded_context, command_type.to_string()))?;
        Some((registered.decide)(
            payload,
            matching_events,
            &[],
            &skilj_core::plugin::DecisionContext::at(jiff::Timestamp::now()),
        ))
    }

    fn dispatch_with(
        &self,
        bounded_context: &str,
        command_type: &str,
        payload: &str,
        matching_events: &[Event],
        snapshots: &[skilj_core::plugin::SnapshotState],
        context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        let bounded_context = self
            .template_cache
            .effective_bounded_context(bounded_context);
        let registered = self
            .command_types
            .get(&(bounded_context, command_type.to_string()))?;
        Some((registered.decide)(
            payload,
            matching_events,
            snapshots,
            context,
        ))
    }

    fn snapshots(&self) -> Option<&dyn skilj_core::plugin::SnapshotDispatcher> {
        Some(&self.snapshots)
    }

    fn required_role(
        &self,
        bounded_context: &str,
        command_type: &str,
    ) -> Option<Option<&'static str>> {
        let bounded_context = self
            .template_cache
            .effective_bounded_context(bounded_context);
        let registered = self
            .command_types
            .get(&(bounded_context, command_type.to_string()))?;
        Some(registered.required_role)
    }

    fn snapshot_name(
        &self,
        bounded_context: &str,
        command_type: &str,
    ) -> Option<Option<&'static str>> {
        let bounded_context = self
            .template_cache
            .effective_bounded_context(bounded_context);
        let registered = self
            .command_types
            .get(&(bounded_context, command_type.to_string()))?;
        Some(registered.snapshot_name)
    }

    fn consistency_query(
        &self,
        bounded_context: &str,
        command_type: &str,
    ) -> Option<Vec<skilj_core::shared::QueryItemMapping>> {
        let bounded_context = self
            .template_cache
            .effective_bounded_context(bounded_context);
        let registered = self
            .command_types
            .get(&(bounded_context, command_type.to_string()))?;
        Some(registered.consistency_query.clone())
    }

    fn dispatch_from_snapshot(
        &self,
        bounded_context: &str,
        command_type: &str,
        payload: &str,
        snapshot_state_json: &str,
        events_since_snapshot: &[Event],
        context: &skilj_core::plugin::DecisionContext,
    ) -> Option<skilj_core::error::Result<CommandDecision>> {
        let bounded_context = self
            .template_cache
            .effective_bounded_context(bounded_context);
        let registered = self
            .command_types
            .get(&(bounded_context, command_type.to_string()))?;
        Some((registered.decide_from_snapshot)(
            payload,
            snapshot_state_json,
            events_since_snapshot,
            context,
        ))
    }
}
