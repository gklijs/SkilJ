//! Which callers each GraphQL root field is for (docs/architecture.md
//! §265). [`ROOT_FIELD_TIERS`] is the one place a root field's tier is
//! declared, and both rules about root fields derive from it:
//! - the per-caller schema (§138) leaves out every root field the caller's
//!   [`RootFieldReach`] doesn't admit, together with every type only those
//!   fields reach, so introspection never offers a field that always fails
//!   for that credential;
//! - a federation subgraph (§194) marks every root field outside
//!   [`RootFieldTier::Read`] `@inaccessible`, and publishes the rest.
//!
//! A tier follows the guard the field's resolver applies; the guards stay
//! as they are, so a field reached anyway (by a caller with no credential,
//! whose schema still has every field) is refused as before (§139).

/// Who a root field is for, by the guard its resolver applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RootFieldTier {
    /// Only an active superadmin (`require_superadmin`).
    Superadmin,
    /// An admin-level mapping on the bounded context the field names, or a
    /// superadmin.
    Admin,
    /// Any caller with a mapping at read level or above, or no mapping at
    /// all: the fields a grant faces at read or write level, which a
    /// federation subgraph publishes.
    Read,
    /// `createSuperadmin`: needs the bootstrap secret, not a Role.
    Bootstrap,
}

/// Which tiers of root fields a schema carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum RootFieldReach {
    /// Every root field: a superadmin's schema, the schema for a caller
    /// with no credential, and the published description.
    #[default]
    All,
    /// [`RootFieldTier::Admin`] and [`RootFieldTier::Read`]: a
    /// non-superadmin with an active admin-level mapping on at least one
    /// bounded context.
    Admin,
    /// [`RootFieldTier::Read`] only: any other authenticated caller.
    Read,
}

impl RootFieldReach {
    /// Whether a schema of this reach carries the root fields of `tier`.
    pub fn admits(self, tier: RootFieldTier) -> bool {
        match self {
            RootFieldReach::All => true,
            RootFieldReach::Admin => matches!(tier, RootFieldTier::Admin | RootFieldTier::Read),
            RootFieldReach::Read => tier == RootFieldTier::Read,
        }
    }

    /// Every reach, for code and tests that go over all of them.
    pub const EVERY: [RootFieldReach; 3] = [
        RootFieldReach::All,
        RootFieldReach::Admin,
        RootFieldReach::Read,
    ];
}

/// Every field of `Query`, `Mutation` and `Subscription`, by its name
/// before the prefix ([`crate::naming::Naming::root`]), with its tier.
/// A unit test checks that the schema's root fields are exactly these.
pub const ROOT_FIELD_TIERS: &[(&str, RootFieldTier)] = {
    use RootFieldTier::{Admin, Bootstrap, Read, Superadmin};
    &[
        // Query
        ("boundedContexts", Superadmin),
        ("capabilityOverview", Superadmin),
        ("capabilityHistory", Superadmin),
        ("masterKeys", Superadmin),
        ("capabilityDelegation", Admin),
        ("projections", Admin),
        ("scheduledEventTypes", Admin),
        ("eventTypes", Admin),
        ("commandTypes", Admin),
        ("queryEvents", Admin),
        ("searchUsedTags", Admin),
        ("countEvents", Admin),
        ("inspectEvent", Admin),
        ("epoch", Read),
        ("inspectSnapshot", Admin),
        ("fetchCommands", Admin),
        ("commandProposals", Admin),
        ("dryRunCommand", Admin),
        ("listPrivateFieldGrants", Read),
        ("parkedDeliveries", Admin),
        ("projectionSchema", Read),
        ("projection", Read),
        // Mutation
        ("createSuperadmin", Bootstrap),
        ("rotateMasterKey", Superadmin),
        ("assignMasterKey", Superadmin),
        ("createRole", Superadmin),
        ("setRoleIdentitySubjectKey", Superadmin),
        ("revokeRole", Superadmin),
        ("grantRoleAccessMapping", Superadmin),
        ("revokeRoleAccessMapping", Superadmin),
        ("grantCapability", Admin),
        ("revokeCapability", Admin),
        ("setDelegableCapabilities", Superadmin),
        ("addBoundedContext", Superadmin),
        ("createBoundedContextFromTemplate", Superadmin),
        ("resyncBoundedContextFromTemplate", Superadmin),
        ("archiveBoundedContext", Admin),
        ("deleteBoundedContext", Superadmin),
        ("setPayloadLimits", Superadmin),
        ("registerEventType", Admin),
        ("registerCommandType", Admin),
        ("registerProjection", Admin),
        ("rebuildProjection", Admin),
        ("discardProjectionRebuild", Admin),
        ("retryParkedDelivery", Admin),
        ("discardParkedDelivery", Admin),
        ("createExternalEventToken", Admin),
        ("createDirectCreationToken", Admin),
        ("createEventReadToken", Admin),
        ("createCommandToken", Admin),
        ("revokeToken", Admin),
        ("submitCommand", Read),
        ("submitCommands", Read),
        ("approveCommand", Admin),
        ("rejectCommand", Admin),
        ("forgetSubject", Admin),
        ("grantPrivateFieldAccessForEvent", Read),
        ("grantPrivateFieldAccessForCommand", Read),
        ("revokePrivateFieldAccess", Read),
        // Subscription
        ("allEvents", Read),
        ("eventsByType", Read),
        ("projectionUpdates", Read),
    ]
};

/// The tier [`ROOT_FIELD_TIERS`] gives the root field `name` (before the
/// prefix), or `None` when it lists no such field.
pub fn tier_of(name: &str) -> Option<RootFieldTier> {
    ROOT_FIELD_TIERS
        .iter()
        .find(|(field, _)| *field == name)
        .map(|(_, tier)| *tier)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_root_field_is_listed_once() {
        let mut seen = std::collections::HashSet::new();
        for (name, _) in ROOT_FIELD_TIERS {
            assert!(seen.insert(*name), "{name} is listed twice");
        }
    }

    #[test]
    fn a_reach_admits_its_own_tiers_and_the_ones_below() {
        use RootFieldTier::*;
        for tier in [Superadmin, Admin, Read, Bootstrap] {
            assert!(RootFieldReach::All.admits(tier));
        }
        assert!(RootFieldReach::Admin.admits(Admin));
        assert!(RootFieldReach::Admin.admits(Read));
        assert!(!RootFieldReach::Admin.admits(Superadmin));
        assert!(!RootFieldReach::Admin.admits(Bootstrap));
        assert!(RootFieldReach::Read.admits(Read));
        assert!(!RootFieldReach::Read.admits(Admin));
        assert!(!RootFieldReach::Read.admits(Superadmin));
        assert!(!RootFieldReach::Read.admits(Bootstrap));
    }
}
