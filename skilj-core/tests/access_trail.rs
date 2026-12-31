//! The access trail (docs/architecture.md §229): every change to who holds
//! what is also an event in the admin bounded context, written in the same
//! transaction, and `fold_access_events` answers what a grant held at a
//! past instant from those events. The fold is pure; the writers and the
//! baseline need Postgres (see `persistence.rs`'s module comment for how
//! the database is found).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::{SignedDuration, Timestamp};
use skilj_core::access_control::{
    self, AccessLevel, PrivateFieldGrant, Role, RoleAccessMapping, RoleStatus, TokenStatus,
};
use skilj_core::access_trail::{fold_access_events, AccessEventKind, AccessEventRecord};
use skilj_core::bootstrap::{ContextCreator, ADMIN_BOUNDED_CONTEXT_NAME};
use skilj_core::db::{self, Pool};
use skilj_core::error::SkiljRejection;
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, EventOrigin};
use skilj_core::shared::generate_token_id;
use std::collections::BTreeSet;

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().expect("a tokio runtime"))
}

static TEST_DB: tokio::sync::OnceCell<Option<Pool>> = tokio::sync::OnceCell::const_new();

/// `baseline_access_events` covers every raw grant in the database, so a
/// test that makes one and then looks at its trail cannot share the
/// database with another test's baseline. Those tests take this first.
static BASELINES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `hard_delete_bounded_context_with_trail` runs `DROP SCHEMA ... CASCADE`,
/// which takes `AccessExclusiveLock` on `public.roles` for foreign keys.
/// The deterministic lock-order tests hold `RowExclusiveLock` on `roles`
/// while waiting in `pg_stat_activity`, so they take `.write()` while deletion
/// tests take `.read()`.
static ROLE_LOCK_OR_SCHEMA_DROP: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

async fn test_pool() -> Option<Pool> {
    TEST_DB.get_or_init(provision).await.clone()
}

async fn provision() -> Option<Pool> {
    let url = skilj_test_support::database_url("skilj_access_trail").await?;
    let pool = match db::connect(&url).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to the test database failed: {e}");
            return None;
        }
    };
    db::migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");
    // From here a failure is the code under test failing, not a missing
    // service, so it fails the run instead of skipping it.
    let existing = db::get_bounded_context(&pool, ADMIN_BOUNDED_CONTEXT_NAME)
        .await
        .expect("reading the admin bounded context");
    if let Some(admin) =
        skilj_core::bootstrap::stamp_admin_bounded_context(existing.as_ref(), Timestamp::now())
    {
        db::insert_bounded_context(&pool, &admin)
            .await
            .expect("creating the admin bounded context");
    }
    db::ensure_access_trail(&pool)
        .await
        .expect("ensuring the access trail");
    Some(pool)
}

fn now() -> jiff::Timestamp {
    Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

async fn seed_role(pool: &Pool) -> Role {
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: format!("subject_{}", generate_token_id()),
        name: "Trail Role".into(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    role
}

async fn seed_bounded_context(pool: &Pool) -> BoundedContext {
    let bc = BoundedContext {
        name: format!("bc_{}", generate_token_id()),
        status: BoundedContextStatus::Active,
        created_at: now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    bc
}

fn mapping(role: &Role, bc: &BoundedContext, level: AccessLevel) -> RoleAccessMapping {
    RoleAccessMapping {
        role: role.clone(),
        bounded_context: bc.clone(),
        level,
        can_read_sensitive: false,
        scope: Some("tenant-a".into()),
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: now(),
        revoked_at: None,
    }
}

async fn trail(pool: &Pool, role: &Role, bc: &BoundedContext) -> Vec<AccessEventRecord> {
    db::list_access_event_records(pool, &role.id, &bc.name)
        .await
        .unwrap()
}

fn kinds(records: &[AccessEventRecord]) -> Vec<AccessEventKind> {
    records.iter().map(|record| record.kind).collect()
}

// --- the fold (pure) ---

fn record(kind: AccessEventKind, at: i64, payload: serde_json::Value) -> AccessEventRecord {
    AccessEventRecord {
        kind,
        payload,
        created_at: Timestamp::new(at, 0).unwrap(),
    }
}

fn at(seconds: i64) -> jiff::Timestamp {
    Timestamp::new(seconds, 0).unwrap()
}

fn history() -> Vec<AccessEventRecord> {
    use serde_json::json;
    vec![
        record(
            AccessEventKind::AccessGranted,
            10,
            json!({"level": "write", "can_read_sensitive": false, "scope": "t"}),
        ),
        record(
            AccessEventKind::CapabilityGranted,
            20,
            json!({"capability": "staff"}),
        ),
        record(
            AccessEventKind::DelegableCapabilitiesSet,
            25,
            json!({"delegable": ["staff", "audit"]}),
        ),
        record(
            AccessEventKind::CapabilityRevoked,
            30,
            json!({"capability": "staff"}),
        ),
        record(AccessEventKind::AccessRevoked, 40, json!({})),
        record(
            AccessEventKind::AccessGranted,
            50,
            json!({"level": "read", "can_read_sensitive": true, "scope": null}),
        ),
    ]
}

#[test]
fn before_the_trail_began_the_answer_is_unknown_not_empty() {
    let answer = fold_access_events(&history(), at(5));
    assert!(!answer.known);
    assert!(!answer.held);
}

#[test]
fn a_capability_is_held_between_its_grant_and_its_revoke() {
    let held = |seconds| {
        fold_access_events(&history(), at(seconds))
            .capabilities
            .contains("staff")
    };
    assert!(!held(15));
    assert!(held(20), "an event at as_of counts");
    assert!(held(29));
    assert!(!held(30));
}

#[test]
fn the_fold_reports_level_scope_and_delegable_as_of_the_instant() {
    let early = fold_access_events(&history(), at(26));
    assert!(early.known && early.held);
    assert_eq!(early.level.as_deref(), Some("write"));
    assert_eq!(early.scope.as_deref(), Some("t"));
    assert_eq!(
        early.delegable,
        BTreeSet::from(["staff".to_string(), "audit".to_string()])
    );
}

#[test]
fn a_revoked_grant_holds_nothing_and_a_new_grant_starts_clean() {
    let revoked = fold_access_events(&history(), at(45));
    assert!(revoked.known);
    assert!(!revoked.held);
    assert!(revoked.capabilities.is_empty() && revoked.delegable.is_empty());
    assert_eq!(revoked.level, None);

    let regranted = fold_access_events(&history(), at(60));
    assert!(regranted.held);
    assert_eq!(regranted.level.as_deref(), Some("read"));
    assert!(regranted.can_read_sensitive);
    assert!(
        regranted.capabilities.is_empty() && regranted.delegable.is_empty(),
        "nothing carries over from the earlier grant"
    );
}

#[test]
fn a_baseline_starts_from_what_the_grant_held() {
    let records = vec![
        record(
            AccessEventKind::AccessBaselined,
            10,
            serde_json::json!({
                "level": "admin", "can_read_sensitive": true, "scope": null,
                "capabilities": ["staff"], "delegable": ["staff"]
            }),
        ),
        record(
            AccessEventKind::CapabilityGranted,
            20,
            serde_json::json!({"capability": "audit"}),
        ),
    ];
    let answer = fold_access_events(&records, at(30));
    assert!(answer.held);
    assert_eq!(
        answer.capabilities,
        BTreeSet::from(["staff".to_string(), "audit".to_string()])
    );
    assert_eq!(answer.delegable, BTreeSet::from(["staff".to_string()]));
}

#[test]
fn every_kind_has_a_schema_naming_the_two_tagged_fields() {
    for kind in AccessEventKind::ALL {
        assert_eq!(AccessEventKind::from_name(kind.name()), Some(kind));
        let schema: serde_json::Value =
            serde_json::from_str(&skilj_core::access_trail::access_event_schema(kind)).unwrap();
        let required = schema["required"].as_array().unwrap();
        assert!(required.contains(&"role_id".into()));
        assert!(required.contains(&"bounded_context".into()));
    }
    assert_eq!(AccessEventKind::from_name("MoneyDeposited"), None);
}

// --- the writers ---

#[test]
fn a_grant_and_its_revoke_each_leave_an_event_with_the_system_origin() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let granted = mapping(&role, &bc, AccessLevel::Write);

        db::grant_role_access_mapping_with_trail(&pool, &granted, Some(&actor.id))
            .await
            .unwrap();
        db::revoke_role_access_mapping_with_trail(&pool, &role.id, &bc.name, now(), &actor.id)
            .await
            .unwrap();

        let records = trail(&pool, &role, &bc).await;
        assert_eq!(
            kinds(&records),
            vec![
                AccessEventKind::AccessGranted,
                AccessEventKind::AccessRevoked
            ]
        );
        assert_eq!(records[0].payload["actor_role_id"], actor.id.as_str());
        assert_eq!(records[0].payload["level"], "write");
        assert_eq!(records[0].payload["scope"], "tenant-a");
        assert_eq!(records[1].payload["reason"], "grant_revoked");

        // The stored event itself: SkiljRecorded, client_id "system",
        // tagged by role and bounded context.
        let stored = db::list_events_for_bounded_context(&pool, ADMIN_BOUNDED_CONTEXT_NAME)
            .await
            .unwrap()
            .into_iter()
            .filter(|event| event.payload.contains(&role.id))
            .collect::<Vec<_>>();
        assert_eq!(stored.len(), 2);
        for event in &stored {
            assert_eq!(event.origin, EventOrigin::SkiljRecorded);
            assert_eq!(event.metadata.client_id, "system");
            let tag = |key: &str| {
                event
                    .tags
                    .iter()
                    .find(|t| t.key == key)
                    .and_then(|t| t.value.clone())
            };
            assert_eq!(tag("role").as_deref(), Some(role.id.as_str()));
            assert_eq!(tag("bounded_context").as_deref(), Some(bc.name.as_str()));
        }
    });
}

#[test]
fn capability_changes_are_recorded_only_when_they_apply() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &mapping(&role, &bc, AccessLevel::Admin),
            Some(&actor.id),
        )
        .await
        .unwrap();

        let change = |grant, via_admin| {
            let pool = pool.clone();
            let (role_id, bc_name, actor_id) = (role.id.clone(), bc.name.clone(), actor.id.clone());
            async move {
                db::change_mapping_capability_with_trail(
                    &pool, &role_id, &bc_name, "staff", grant, &actor_id, via_admin,
                )
                .await
                .unwrap()
            }
        };
        assert!(change(true, false).await);
        assert!(!change(true, false).await, "already held: nothing applied");
        assert!(change(false, true).await, "the revoke applies");
        assert!(
            !change(false, true).await,
            "no longer held: nothing applied"
        );

        assert!(db::set_mapping_delegable_with_trail(
            &pool,
            &role.id,
            &bc.name,
            &BTreeSet::from(["staff".to_string()]),
            &actor.id,
        )
        .await
        .unwrap());

        let records = trail(&pool, &role, &bc).await;
        assert_eq!(
            kinds(&records),
            vec![
                AccessEventKind::AccessGranted,
                AccessEventKind::CapabilityGranted,
                AccessEventKind::CapabilityRevoked,
                AccessEventKind::DelegableCapabilitiesSet,
            ],
            "the two no-ops left nothing behind"
        );
        assert_eq!(records[1].payload["via"], "superadmin");
        assert_eq!(records[2].payload["via"], "admin");
        assert_eq!(records[3].payload["delegable"][0], "staff");
    });
}

#[test]
fn a_capability_change_on_a_revoked_grant_applies_nothing_and_records_nothing() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &mapping(&role, &bc, AccessLevel::Read),
            Some(&actor.id),
        )
        .await
        .unwrap();
        db::revoke_role_access_mapping_with_trail(&pool, &role.id, &bc.name, now(), &actor.id)
            .await
            .unwrap();

        assert!(!db::change_mapping_capability_with_trail(
            &pool, &role.id, &bc.name, "staff", true, &actor.id, false,
        )
        .await
        .unwrap());
        assert_eq!(trail(&pool, &role, &bc).await.len(), 2);
    });
}

#[test]
fn revoking_a_role_records_one_event_per_ended_grant() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let (bc_a, bc_b) = (
            seed_bounded_context(&pool).await,
            seed_bounded_context(&pool).await,
        );
        let revoked_at = now();
        for bc in [&bc_a, &bc_b] {
            let granted = mapping(&role, bc, AccessLevel::Read);
            db::grant_role_access_mapping_with_trail(&pool, &granted, Some(&actor.id))
                .await
                .unwrap();
        }
        let revoked_role = Role {
            status: RoleStatus::Revoked,
            revoked_at: Some(revoked_at),
            ..role.clone()
        };
        let mut revoked_contexts = db::revoke_role_and_mappings(&pool, &revoked_role, &actor.id)
            .await
            .unwrap();
        revoked_contexts.sort();
        let mut expected_contexts = vec![bc_a.name.clone(), bc_b.name.clone()];
        expected_contexts.sort();
        assert_eq!(revoked_contexts, expected_contexts);

        for bc in [&bc_a, &bc_b] {
            let records = trail(&pool, &role, bc).await;
            assert_eq!(
                kinds(&records),
                vec![
                    AccessEventKind::AccessGranted,
                    AccessEventKind::AccessRevoked
                ]
            );
            assert_eq!(records[1].payload["reason"], "role_revoked");
            assert_eq!(records[1].payload["actor_role_id"], actor.id.as_str());
        }
    });
}

/// A role's revocation takes every one of its mapping rows before the
/// admin context's `sequence`, as every other writer does. It used to take
/// the second row while holding the sequence lock from the first row's
/// event, which deadlocked with a baseline holding that second row and
/// waiting for the sequence (`40P01`).
#[test]
fn revoking_a_role_waits_for_a_baseline_holding_one_of_its_rows_without_holding_the_sequence() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let (first, second) = (
            seed_bounded_context(&pool).await,
            seed_bounded_context(&pool).await,
        );
        let (first, second) = if first.name < second.name {
            (first, second)
        } else {
            (second, first)
        };
        let revoked_at = now();
        for bc in [&first, &second] {
            let granted = mapping(&role, bc, AccessLevel::Read);
            db::grant_role_access_mapping_with_trail(&pool, &granted, Some(&actor.id))
                .await
                .unwrap();
        }

        // A baseline at the second row: holding it, about to take the
        // sequence.
        let mut baseline = pool.begin().await.unwrap();
        sqlx::query(
            "SELECT 1 FROM role_access_mappings \
             WHERE role_id = $1 AND bounded_context = $2 AND status = 'active' FOR UPDATE",
        )
        .bind(&role.id)
        .bind(&second.name)
        .execute(&mut *baseline)
        .await
        .unwrap();
        let revocation = {
            let pool = pool.clone();
            let revoked_role = Role {
                status: RoleStatus::Revoked,
                revoked_at: Some(revoked_at),
                ..role.clone()
            };
            let actor = actor.id.clone();
            tokio::spawn(
                async move { db::revoke_role_and_mappings(&pool, &revoked_role, &actor).await },
            )
        };
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(!revocation.is_finished(), "waits for the baseline's row");
        // The baseline gets the sequence: the revocation holds no sequence
        // lock while it waits.
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT next_value FROM \"bc_{ADMIN_BOUNDED_CONTEXT_NAME}\".sequence FOR UPDATE"
            )))
            .execute(&mut *baseline),
        )
        .await
        .expect("the sequence is free")
        .unwrap();
        baseline.rollback().await.unwrap();
        revocation.await.unwrap().unwrap();
        for bc in [&first, &second] {
            assert_eq!(
                kinds(&trail(&pool, &role, bc).await),
                vec![
                    AccessEventKind::AccessGranted,
                    AccessEventKind::AccessRevoked
                ]
            );
        }
    });
}

#[test]
fn the_admin_log_stays_gapless_across_many_writers() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let actor = seed_role(&pool).await;
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let pool = pool.clone();
            let actor_id = actor.id.clone();
            tasks.push(tokio::spawn(async move {
                let role = seed_role(&pool).await;
                let bc = seed_bounded_context(&pool).await;
                db::grant_role_access_mapping_with_trail(
                    &pool,
                    &mapping(&role, &bc, AccessLevel::Read),
                    Some(&actor_id),
                )
                .await
                .unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        let events = db::list_events_for_bounded_context(&pool, ADMIN_BOUNDED_CONTEXT_NAME)
            .await
            .unwrap();
        for (index, event) in events.iter().enumerate() {
            assert_eq!(event.sequence, index as i64, "no gap, no duplicate");
        }
    });
}

// --- private-field grants ---

fn blanket_grant(grantor: &Role, grantee: &Role, bc: &BoundedContext) -> PrivateFieldGrant {
    PrivateFieldGrant {
        id: generate_token_id(),
        bounded_context: bc.clone(),
        grantor: grantor.clone(),
        grantee: grantee.clone(),
        event_sequence: None,
        command_id: None,
        field: None,
        status: TokenStatus::Active,
        created_at: now(),
        revoked_at: None,
    }
}

/// The admin context's events that mention `grant_id`, oldest first, as
/// `(event type name, payload)`.
async fn private_field_events(pool: &Pool, grant_id: &str) -> Vec<(String, serde_json::Value)> {
    db::list_events_for_bounded_context(pool, ADMIN_BOUNDED_CONTEXT_NAME)
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.payload.contains(grant_id))
        .map(|event| {
            (
                event.event_type.name.clone(),
                serde_json::from_str(&event.payload).unwrap(),
            )
        })
        .collect()
}

#[test]
fn a_private_field_grant_and_its_revoke_are_recorded_by_the_grantee() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let grantor = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let grant = blanket_grant(&grantor, &grantee, &bc);

        db::grant_private_field_access_with_trail(&pool, &grant)
            .await
            .unwrap();
        let revoked = PrivateFieldGrant {
            status: TokenStatus::Revoked,
            revoked_at: Some(now()),
            ..grant.clone()
        };
        let first = db::revoke_private_field_access_with_trail(&pool, &revoked)
            .await
            .unwrap();
        let second = db::revoke_private_field_access_with_trail(&pool, &revoked)
            .await
            .unwrap();

        assert!(first);
        assert!(!second, "an already revoked grant records nothing");
        let events = private_field_events(&pool, &grant.id).await;
        assert_eq!(
            events
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            vec!["PrivateFieldAccessGranted", "PrivateFieldAccessRevoked"]
        );
        for (_, payload) in &events {
            assert_eq!(payload["role_id"], grantee.id.as_str());
            assert_eq!(payload["actor_role_id"], grantor.id.as_str());
            assert_eq!(payload["bounded_context"], bc.name.as_str());
            assert_eq!(payload["grant_id"], grant.id.as_str());
        }
        assert!(events[0].1["event_sequence"].is_null() && events[0].1["command_id"].is_null());

        // The grantee's mapping history is not touched by it.
        assert!(trail(&pool, &grantee, &bc).await.is_empty());
        assert!(!fold_access_events(&[], now()).known);
    });
}

#[test]
fn a_private_field_grant_that_cannot_be_recorded_is_not_made() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let grantor = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let grant = blanket_grant(&grantor, &grantee, &bc);
        // The grant row and its event commit together: a second insert of
        // the same id fails on the primary key and leaves one event.
        db::grant_private_field_access_with_trail(&pool, &grant)
            .await
            .unwrap();
        assert!(db::grant_private_field_access_with_trail(&pool, &grant)
            .await
            .is_err());
        assert_eq!(private_field_events(&pool, &grant.id).await.len(), 1);
    });
}

#[test]
fn a_private_field_grant_for_a_missing_command_is_an_error_not_a_panic() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = BASELINES.lock().await;
        let grantor = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let mut grant = blanket_grant(&grantor, &grantee, &bc);
        grant.command_id = Some("no-such-command".into());
        for result in [
            db::insert_private_field_grant(&pool, &grant).await,
            db::grant_private_field_access_with_trail(&pool, &grant).await,
        ] {
            assert!(matches!(
                result,
                Err(skilj_core::Error::Database(sqlx::Error::RowNotFound))
            ));
        }
        assert!(db::get_private_field_grant(&pool, &bc.name, &grant.id)
            .await
            .unwrap()
            .is_none());
        assert!(private_field_events(&pool, &grant.id).await.is_empty());
    });
}

#[test]
fn private_field_events_carry_the_record_they_name_and_nothing_personal() {
    let grantor = Role {
        identity_subject_key: None,
        id: "grantor".into(),
        external_subject: "someone@example.com".into(),
        name: "Some Person".into(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: now(),
        revoked_at: None,
    };
    let grantee = Role {
        id: "grantee".into(),
        ..grantor.clone()
    };
    let bc = BoundedContext {
        name: "helpdesk".into(),
        status: BoundedContextStatus::Active,
        created_at: now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    let grant = PrivateFieldGrant {
        event_sequence: Some(42),
        ..blanket_grant(&grantor, &grantee, &bc)
    };
    let payload = skilj_core::access_trail::AccessChange::private_field_granted(&grant).payload();
    assert!(!payload.contains("someone@example.com") && !payload.contains("Some Person"));
    let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(payload["event_sequence"], 42);
    assert_eq!(payload["role_id"], "grantee");
    assert_eq!(payload["actor_role_id"], "grantor");
}

/// A context provisioned before grants could name a field: the startup
/// patch adds the column, repeatably, and a grant already there keeps its
/// record-wide meaning (issue #155).
#[test]
fn a_grant_from_before_the_field_column_reads_back_naming_no_field() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let grantor = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let grant_id = generate_token_id();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE \"bc_{}\".private_field_grants DROP COLUMN field",
            bc.name
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO \"bc_{}\".private_field_grants \
             (id, grantor_role_id, grantee_role_id, status, created_at) \
             VALUES ($1, $2, $3, 'active', now())",
            bc.name
        )))
        .bind(&grant_id)
        .bind(&grantor.id)
        .bind(&grantee.id)
        .execute(&pool)
        .await
        .unwrap();

        db::ensure_private_field_grants_table(&pool, &bc.name)
            .await
            .unwrap();
        db::ensure_private_field_grants_table(&pool, &bc.name)
            .await
            .unwrap();

        let grant = db::get_private_field_grant(&pool, &bc.name, &grant_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(grant.field, None);
        assert_eq!(grant.grantee, grantee);
        let active = db::list_active_private_field_grants_for_grantee(&pool, &bc.name, &grantee)
            .await
            .unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].field, None);
    });
}

#[test]
fn deleting_a_bounded_context_ends_its_active_grants_in_the_trail() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let deleter = seed_role(&pool).await;
        let held = seed_role(&pool).await;
        let already_revoked = seed_role(&pool).await;
        let sharer = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let mut with_capability = mapping(&held, &bc, AccessLevel::Write);
        with_capability.capabilities = ["support".to_string()].into();
        db::grant_role_access_mapping_with_trail(&pool, &with_capability, None)
            .await
            .unwrap();
        db::grant_role_access_mapping_with_trail(
            &pool,
            &mapping(&already_revoked, &bc, AccessLevel::Read),
            None,
        )
        .await
        .unwrap();
        db::revoke_role_access_mapping_with_trail(
            &pool,
            &already_revoked.id,
            &bc.name,
            now(),
            &deleter.id,
        )
        .await
        .unwrap();
        let open_share = blanket_grant(&sharer, &held, &bc);
        db::grant_private_field_access_with_trail(&pool, &open_share)
            .await
            .unwrap();
        let closed_share = blanket_grant(&sharer, &already_revoked, &bc);
        db::grant_private_field_access_with_trail(&pool, &closed_share)
            .await
            .unwrap();
        db::revoke_private_field_access_with_trail(
            &pool,
            &PrivateFieldGrant {
                status: TokenStatus::Revoked,
                revoked_at: Some(now()),
                ..closed_share.clone()
            },
        )
        .await
        .unwrap();

        let _ddl_guard = ROLE_LOCK_OR_SCHEMA_DROP.read().await;
        db::hard_delete_bounded_context_with_trail(&pool, &bc.name, &deleter.id)
            .await
            .unwrap();

        let held_trail = trail(&pool, &held, &bc).await;
        assert_eq!(
            kinds(&held_trail),
            vec![
                AccessEventKind::AccessGranted,
                AccessEventKind::AccessRevoked
            ]
        );
        let ended = &held_trail[1].payload;
        assert_eq!(ended["reason"], "bounded_context_deleted");
        assert_eq!(ended["actor_role_id"], deleter.id.as_str());
        assert!(
            !fold_access_events(&held_trail, now()).held,
            "a deleted context's grants are no longer held"
        );
        assert_eq!(
            kinds(&trail(&pool, &already_revoked, &bc).await),
            vec![
                AccessEventKind::AccessGranted,
                AccessEventKind::AccessRevoked
            ],
            "a grant that was already revoked is not revoked twice"
        );

        let open = private_field_events(&pool, &open_share.id).await;
        assert_eq!(
            open.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
            vec!["PrivateFieldAccessGranted", "PrivateFieldAccessRevoked"]
        );
        assert_eq!(open[1].1["reason"], "bounded_context_deleted");
        assert_eq!(open[1].1["actor_role_id"], deleter.id.as_str());
        assert_eq!(private_field_events(&pool, &closed_share.id).await.len(), 2);
    });
}

#[test]
fn deleting_a_bounded_context_nobody_was_granted_in_records_nothing() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let deleter = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let _ddl_guard = ROLE_LOCK_OR_SCHEMA_DROP.read().await;
        db::hard_delete_bounded_context_with_trail(&pool, &bc.name, &deleter.id)
            .await
            .unwrap();
        assert!(db::get_bounded_context(&pool, &bc.name)
            .await
            .unwrap()
            .is_none());
    });
}

#[test]
fn a_baseline_does_not_resurrect_a_grant_revoked_after_it_listed() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = BASELINES.lock().await;
        let role = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        // A raw grant, which only the baseline would record.
        db::insert_role_access_mapping(&pool, &mapping(&role, &bc, AccessLevel::Read))
            .await
            .unwrap();

        // A revoke in flight: the row is locked and already revoked in its
        // transaction, so the baseline's listing still sees it active.
        let mut revoke = pool.begin().await.unwrap();
        assert!(
            db::revoke_active_role_access_mapping(&mut *revoke, &role.id, &bc.name, now())
                .await
                .unwrap()
        );
        let baseline = tokio::spawn({
            let pool = pool.clone();
            async move { db::baseline_access_events(&pool).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        skilj_core::db::commit(revoke).await.unwrap();
        baseline.await.unwrap().unwrap();

        assert!(
            trail(&pool, &role, &bc).await.is_empty(),
            "a grant revoked before the baseline got to it is not baselined"
        );
    });
}

#[test]
fn a_deletion_waits_for_a_private_field_grant_in_flight_and_records_it() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let deleter = seed_role(&pool).await;
        let grantor = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let grant_id = generate_token_id();

        // Acquire the shared guard before opening `share` so Tokio's write-preferring
        // RwLock cannot block `share.commit()` behind a waiting DDL-exclusivity writer.
        let _ddl_guard = ROLE_LOCK_OR_SCHEMA_DROP.read().await;
        // A grant inserted and not yet committed when the deletion starts.
        let mut share = pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO \"bc_{}\".private_field_grants \
             (id, grantor_role_id, grantee_role_id, status, created_at) \
             VALUES ($1, $2, $3, 'active', now())",
            bc.name
        )))
        .bind(&grant_id)
        .bind(&grantor.id)
        .bind(&grantee.id)
        .execute(&mut *share)
        .await
        .unwrap();
        let deletion = tokio::spawn({
            let pool = pool.clone();
            let name = bc.name.clone();
            let deleter = deleter.id.clone();
            async move { db::hard_delete_bounded_context_with_trail(&pool, &name, &deleter).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(!deletion.is_finished(), "the deletion waits for the grant");
        skilj_core::db::commit(share).await.unwrap();
        deletion.await.unwrap().unwrap();

        let events = private_field_events(&pool, &grant_id).await;
        assert_eq!(
            events.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
            vec!["PrivateFieldAccessRevoked"],
            "the grant committed before the drop is ended in the trail"
        );
    });
}

#[test]
fn a_stale_registered_schema_is_refreshed_at_startup() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let admin = db::require_admin_bounded_context(&pool).await.unwrap();
        let kind = AccessEventKind::PrivateFieldAccessRevoked;
        let wanted = skilj_core::access_trail::access_event_type(&admin, kind);
        let mut stale = wanted.clone();
        stale.schema = r#"{"type":"object"}"#.to_string();
        db::upsert_event_type(&pool, &stale).await.unwrap();

        db::register_access_event_types(&pool).await.unwrap();

        let stored = db::get_event_type(&pool, &admin.name, kind.name())
            .await
            .unwrap()
            .unwrap();
        let parse = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
        assert_eq!(parse(&stored.schema), parse(&wanted.schema));
    });
}

#[test]
fn the_fold_ignores_private_field_events() {
    use serde_json::json;
    let events = vec![record(
        AccessEventKind::PrivateFieldAccessGranted,
        10,
        json!({"grant_id": "g"}),
    )];
    assert_eq!(fold_access_events(&events, at(100)), Default::default());
}

// --- the baseline ---

#[test]
fn a_grant_with_no_history_is_baselined_once() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = BASELINES.lock().await;
        let role = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let mut raw = mapping(&role, &bc, AccessLevel::Admin);
        raw.capabilities = BTreeSet::from(["staff".to_string()]);
        raw.delegable = BTreeSet::from(["staff".to_string()]);
        // A writer that records nothing: a grant from before the trail.
        db::insert_role_access_mapping(&pool, &raw).await.unwrap();
        assert!(trail(&pool, &role, &bc).await.is_empty());

        db::baseline_access_events(&pool).await.unwrap();
        // Not asserted on the returned count: the tests of this binary share
        // one database, and another test's raw grant may be baselined by
        // either call. This grant's own trail is what must not grow.
        db::baseline_access_events(&pool).await.unwrap();

        let records = trail(&pool, &role, &bc).await;
        assert_eq!(
            kinds(&records),
            vec![AccessEventKind::AccessBaselined],
            "a covered grant is not baselined again"
        );
        let answer = fold_access_events(&records, now() + SignedDuration::from_secs(1));
        assert!(answer.held);
        assert_eq!(answer.level.as_deref(), Some("admin"));
        assert_eq!(answer.capabilities, raw.capabilities);
        assert_eq!(answer.delegable, raw.delegable);
    });
}

#[test]
fn instances_baselining_together_write_one_event_per_grant() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = BASELINES.lock().await;
        let role = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::insert_role_access_mapping(&pool, &mapping(&role, &bc, AccessLevel::Read))
            .await
            .unwrap();

        let tasks: Vec<_> = (0..4)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move { db::baseline_access_events(&pool).await.unwrap() })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(trail(&pool, &role, &bc).await.len(), 1);
    });
}

#[test]
fn a_raw_grant_with_a_capability_event_is_still_baselined() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = BASELINES.lock().await;
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::insert_role_access_mapping(&pool, &mapping(&role, &bc, AccessLevel::Write))
            .await
            .unwrap();
        // A change after a raw write records `CapabilityGranted` and no start.
        assert!(db::change_mapping_capability_with_trail(
            &pool, &role.id, &bc.name, "staff", true, &actor.id, false,
        )
        .await
        .unwrap());
        assert_eq!(kinds(&trail(&pool, &role, &bc).await).len(), 1);

        db::baseline_access_events(&pool).await.unwrap();

        let records = trail(&pool, &role, &bc).await;
        assert_eq!(
            kinds(&records),
            vec![
                AccessEventKind::CapabilityGranted,
                AccessEventKind::AccessBaselined
            ]
        );
        let answer = fold_access_events(&records, now() + SignedDuration::from_secs(1));
        assert!(answer.held, "an active grant is held");
        assert_eq!(answer.capabilities, BTreeSet::from(["staff".to_string()]));
    });
}

#[test]
fn a_raw_regrant_after_a_revoke_is_baselined() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = BASELINES.lock().await;
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &mapping(&role, &bc, AccessLevel::Read),
            Some(&actor.id),
        )
        .await
        .unwrap();
        db::revoke_role_access_mapping_with_trail(&pool, &role.id, &bc.name, now(), &actor.id)
            .await
            .unwrap();
        db::insert_role_access_mapping(&pool, &mapping(&role, &bc, AccessLevel::Admin))
            .await
            .unwrap();

        db::baseline_access_events(&pool).await.unwrap();

        let records = trail(&pool, &role, &bc).await;
        assert_eq!(
            records.last().unwrap().kind,
            AccessEventKind::AccessBaselined
        );
        let answer = fold_access_events(&records, now() + SignedDuration::from_secs(1));
        assert!(answer.held);
        assert_eq!(answer.level.as_deref(), Some("admin"));
    });
}

#[test]
fn a_revoke_of_a_grant_that_is_already_revoked_records_nothing() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &mapping(&role, &bc, AccessLevel::Read),
            Some(&actor.id),
        )
        .await
        .unwrap();

        let first =
            db::revoke_role_access_mapping_with_trail(&pool, &role.id, &bc.name, now(), &actor.id)
                .await
                .unwrap();
        let second =
            db::revoke_role_access_mapping_with_trail(&pool, &role.id, &bc.name, now(), &actor.id)
                .await
                .unwrap();

        assert!(first);
        assert!(!second, "nothing was left to revoke");
        assert_eq!(
            kinds(&trail(&pool, &role, &bc).await),
            vec![
                AccessEventKind::AccessGranted,
                AccessEventKind::AccessRevoked
            ]
        );
    });
}

#[test]
fn a_grant_made_with_capabilities_records_them() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let mut granted = mapping(&role, &bc, AccessLevel::Admin);
        granted.capabilities = BTreeSet::from(["staff".to_string()]);
        granted.delegable = BTreeSet::from(["audit".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &granted, Some(&actor.id))
            .await
            .unwrap();

        let answer = fold_access_events(
            &trail(&pool, &role, &bc).await,
            now() + SignedDuration::from_secs(1),
        );
        assert_eq!(answer.capabilities, granted.capabilities);
        assert_eq!(answer.delegable, granted.delegable);
    });
}

#[test]
fn a_stored_event_that_does_not_parse_is_an_error_not_a_gap() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        // Excludes every baseline while an admin payload is broken below.
        let _serial = BASELINES.lock().await;
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &mapping(&role, &bc, AccessLevel::Read),
            Some(&actor.id),
        )
        .await
        .unwrap();
        // Revoked, so no other test's baseline reads the row broken below.
        db::revoke_role_access_mapping_with_trail(&pool, &role.id, &bc.name, now(), &actor.id)
            .await
            .unwrap();
        let schema = format!("\"bc_{ADMIN_BOUNDED_CONTEXT_NAME}\"");
        let like = format!("%{}%", role.id);
        let originals: Vec<(i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT sequence, payload FROM {schema}.events WHERE payload LIKE $1"
        )))
        .bind(&like)
        .fetch_all(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.events SET payload = 'not json' WHERE payload LIKE $1"
        )))
        .bind(&like)
        .execute(&pool)
        .await
        .unwrap();

        let read = db::list_access_event_records(&pool, &role.id, &bc.name).await;

        for (sequence, payload) in originals {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {schema}.events SET payload = $1 WHERE sequence = $2"
            )))
            .bind(payload)
            .bind(sequence)
            .execute(&pool)
            .await
            .unwrap();
        }
        assert!(
            read.is_err(),
            "a trail that cannot be read in full is not answered from part of it"
        );
    });
}

#[test]
fn a_revoked_grant_with_no_history_is_not_invented() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = BASELINES.lock().await;
        let role = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let revoked = RoleAccessMapping {
            status: RoleStatus::Revoked,
            revoked_at: Some(now()),
            ..mapping(&role, &bc, AccessLevel::Read)
        };
        db::insert_role_access_mapping(&pool, &revoked)
            .await
            .unwrap();
        db::baseline_access_events(&pool).await.unwrap();
        assert!(trail(&pool, &role, &bc).await.is_empty());
    });
}

#[test]
fn the_registered_types_are_the_eight_and_registering_again_changes_nothing() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        db::register_access_event_types(&pool).await.unwrap();
        for kind in AccessEventKind::ALL {
            let registered = db::get_event_type(&pool, ADMIN_BOUNDED_CONTEXT_NAME, kind.name())
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{} is registered", kind.name()));
            assert!(!registered.external_creation_allowed);
            assert!(!registered.direct_creation_allowed);
            assert!(!registered.system_triggered_allowed);
            assert_eq!(registered.schema_version, 1);
        }
        // The origin check is widened once and stays so.
        db::ensure_admin_events_origin_kind(&pool).await.unwrap();
    });
}

async fn single_connection_pool(pool: &Pool) -> (Pool, i32) {
    let single = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .min_connections(1)
        .idle_timeout(None)
        .max_lifetime(None)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let (pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
        .fetch_one(&single)
        .await
        .unwrap();
    (single, pid)
}

async fn wait_until_pid_blocked_on_lock(pool: &Pool, pid: i32, query_prefix: &str) {
    for attempt in 0.. {
        let waiting: Option<(i32,)> = sqlx::query_as(
            "SELECT pid FROM pg_stat_activity \
             WHERE wait_event_type = 'Lock' AND pid = $1 AND query LIKE $2",
        )
        .bind(pid)
        .bind(query_prefix)
        .fetch_optional(pool)
        .await
        .unwrap();
        if waiting.is_some() {
            return;
        }
        assert!(
            attempt < 3000,
            "backend {pid} never blocked on a Lock for {query_prefix:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Deterministic lock-ordered concurrency test: `revoke_role_and_mappings`
/// takes the `roles` row lock first and pauses on an existing mapping row,
/// blocking a concurrent `grant_role_access_mapping_with_trail` on `roles`
/// until the revoke commits, after which the grant rejects with `RoleNotActive`.
#[test]
fn revoke_holding_roles_lock_blocks_concurrent_grant_and_rejects_with_role_not_active() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc_existing = seed_bounded_context(&pool).await;
        let bc_new = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &mapping(&role, &bc_existing, AccessLevel::Read),
            Some(&actor.id),
        )
        .await
        .unwrap();

        let (control, _) = single_connection_pool(&pool).await;
        let (blocker_pool, _) = single_connection_pool(&pool).await;
        let (revoke_pool, revoke_pid) = single_connection_pool(&pool).await;
        let (grant_pool, grant_pid) = single_connection_pool(&pool).await;

        let mut blocker = blocker_pool.begin().await.unwrap();
        sqlx::query(
            "SELECT 1 FROM role_access_mappings \
             WHERE role_id = $1 AND bounded_context = $2 AND status = 'active' FOR UPDATE",
        )
        .bind(&role.id)
        .bind(&bc_existing.name)
        .execute(&mut *blocker)
        .await
        .unwrap();

        let revoked_role = Role {
            status: RoleStatus::Revoked,
            revoked_at: Some(now()),
            ..role.clone()
        };
        let revoke_task = {
            let actor_id = actor.id.clone();
            tokio::spawn(async move {
                db::revoke_role_and_mappings(&revoke_pool, &revoked_role, &actor_id).await
            })
        };
        wait_until_pid_blocked_on_lock(
            &control,
            revoke_pid,
            "SELECT bounded_context FROM role_access_mappings%",
        )
        .await;

        let new_mapping = mapping(&role, &bc_new, AccessLevel::Write);
        let grant_task = {
            let actor_id = actor.id.clone();
            tokio::spawn(async move {
                db::grant_role_access_mapping_with_trail(&grant_pool, &new_mapping, Some(&actor_id))
                    .await
            })
        };
        wait_until_pid_blocked_on_lock(&control, grant_pid, "SELECT status FROM roles%").await;

        blocker.rollback().await.unwrap();

        let revoked_contexts = revoke_task.await.unwrap().unwrap();
        assert_eq!(revoked_contexts, vec![bc_existing.name.clone()]);
        let grant_err = grant_task
            .await
            .unwrap()
            .expect_err("grant after concurrent role revocation must fail");
        assert_eq!(
            grant_err.code(),
            access_control::Error::RoleNotActive.code()
        );

        assert!(
            db::get_active_role_access_mapping(&pool, &role.id, &bc_new.name)
                .await
                .unwrap()
                .is_none()
        );
        assert!(trail(&pool, &role, &bc_new).await.is_empty());
        assert_eq!(
            kinds(&trail(&pool, &role, &bc_existing).await),
            vec![
                AccessEventKind::AccessGranted,
                AccessEventKind::AccessRevoked
            ]
        );
    });
}

/// Deterministic lock-ordered concurrency test: when `grant_role_access_mapping_with_trail`
/// takes the `roles` lock first and pauses before commit, a concurrent
/// `revoke_role_and_mappings` blocks on `roles`, then loads and revokes BOTH
/// the pre-existing mapping and the newly committed one in the same transaction.
#[test]
fn grant_committing_first_has_both_preexisting_and_new_mappings_revoked_and_trailed() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc_existing = seed_bounded_context(&pool).await;
        let bc_new = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &mapping(&role, &bc_existing, AccessLevel::Read),
            Some(&actor.id),
        )
        .await
        .unwrap();

        let (control, _) = single_connection_pool(&pool).await;
        let (blocker_pool, _) = single_connection_pool(&pool).await;
        let (grant_pool, grant_pid) = single_connection_pool(&pool).await;
        let (revoke_pool, revoke_pid) = single_connection_pool(&pool).await;

        let admin_schema = format!("\"bc_{ADMIN_BOUNDED_CONTEXT_NAME}\"");
        let mut blocker = blocker_pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT next_value FROM {admin_schema}.sequence FOR UPDATE"
        )))
        .execute(&mut *blocker)
        .await
        .unwrap();

        let new_mapping = mapping(&role, &bc_new, AccessLevel::Write);
        let grant_task = {
            let actor_id = actor.id.clone();
            tokio::spawn(async move {
                db::grant_role_access_mapping_with_trail(&grant_pool, &new_mapping, Some(&actor_id))
                    .await
            })
        };
        wait_until_pid_blocked_on_lock(
            &control,
            grant_pid,
            &format!("UPDATE {admin_schema}.sequence%"),
        )
        .await;

        let revoked_role = Role {
            status: RoleStatus::Revoked,
            revoked_at: Some(now()),
            ..role.clone()
        };
        let revoke_task = {
            let actor_id = actor.id.clone();
            tokio::spawn(async move {
                db::revoke_role_and_mappings(&revoke_pool, &revoked_role, &actor_id).await
            })
        };
        wait_until_pid_blocked_on_lock(&control, revoke_pid, "UPDATE roles%").await;

        blocker.rollback().await.unwrap();

        grant_task.await.unwrap().unwrap();
        let mut revoked_contexts = revoke_task.await.unwrap().unwrap();
        revoked_contexts.sort();
        let mut expected = vec![bc_existing.name.clone(), bc_new.name.clone()];
        expected.sort();
        assert_eq!(revoked_contexts, expected);

        assert!(
            db::list_active_role_access_mappings_for_role(&pool, &role.id)
                .await
                .unwrap()
                .is_empty()
        );
        for bc in [&bc_existing, &bc_new] {
            assert_eq!(
                kinds(&trail(&pool, &role, bc).await),
                vec![
                    AccessEventKind::AccessGranted,
                    AccessEventKind::AccessRevoked
                ]
            );
        }
    });
}

/// Deterministic concurrent double `revoke_role_and_mappings`: the second caller
/// blocks on the `roles` row lock and returns `RoleNotActive` once the first commits.
#[test]
fn concurrent_double_revoke_second_returns_role_not_active() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let role = seed_role(&pool).await;
        let actor = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &mapping(&role, &bc, AccessLevel::Read),
            Some(&actor.id),
        )
        .await
        .unwrap();

        let (control, _) = single_connection_pool(&pool).await;
        let (blocker_pool, _) = single_connection_pool(&pool).await;
        let (revoke1_pool, revoke1_pid) = single_connection_pool(&pool).await;
        let (revoke2_pool, revoke2_pid) = single_connection_pool(&pool).await;

        let mut blocker = blocker_pool.begin().await.unwrap();
        sqlx::query(
            "SELECT 1 FROM role_access_mappings \
             WHERE role_id = $1 AND bounded_context = $2 AND status = 'active' FOR UPDATE",
        )
        .bind(&role.id)
        .bind(&bc.name)
        .execute(&mut *blocker)
        .await
        .unwrap();

        let revoked_role = Role {
            status: RoleStatus::Revoked,
            revoked_at: Some(now()),
            ..role.clone()
        };
        let revoke1 = {
            let revoked_role = revoked_role.clone();
            let actor_id = actor.id.clone();
            tokio::spawn(async move {
                db::revoke_role_and_mappings(&revoke1_pool, &revoked_role, &actor_id).await
            })
        };
        wait_until_pid_blocked_on_lock(
            &control,
            revoke1_pid,
            "SELECT bounded_context FROM role_access_mappings%",
        )
        .await;

        let revoke2 = {
            let actor_id = actor.id.clone();
            tokio::spawn(async move {
                db::revoke_role_and_mappings(&revoke2_pool, &revoked_role, &actor_id).await
            })
        };
        wait_until_pid_blocked_on_lock(&control, revoke2_pid, "UPDATE roles%").await;

        blocker.rollback().await.unwrap();

        assert_eq!(revoke1.await.unwrap().unwrap(), vec![bc.name.clone()]);
        let err = revoke2
            .await
            .unwrap()
            .expect_err("second concurrent revoke must fail with RoleNotActive");
        assert_eq!(err.code(), access_control::Error::RoleNotActive.code());
        assert_eq!(
            kinds(&trail(&pool, &role, &bc).await),
            vec![
                AccessEventKind::AccessGranted,
                AccessEventKind::AccessRevoked
            ]
        );
    });
}

/// Multi-iteration concurrent spawn race between `revoke_role_and_mappings` and
/// `grant_role_access_mapping_with_trail`: never leaves an active mapping on a revoked role.
#[test]
fn concurrent_revoke_and_grant_race_never_leaves_active_mapping_on_revoked_role() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let actor = seed_role(&pool).await;
        for _ in 0..20 {
            let role = seed_role(&pool).await;
            let bc = seed_bounded_context(&pool).await;
            let new_mapping = mapping(&role, &bc, AccessLevel::Write);
            let revoked_role = Role {
                status: RoleStatus::Revoked,
                revoked_at: Some(now()),
                ..role.clone()
            };

            let revoke_task = {
                let pool = pool.clone();
                let actor_id = actor.id.clone();
                tokio::spawn(async move {
                    db::revoke_role_and_mappings(&pool, &revoked_role, &actor_id).await
                })
            };
            let grant_task = {
                let pool = pool.clone();
                let actor_id = actor.id.clone();
                tokio::spawn(async move {
                    db::grant_role_access_mapping_with_trail(&pool, &new_mapping, Some(&actor_id))
                        .await
                })
            };

            let (revoke_res, grant_res) = tokio::join!(revoke_task, grant_task);
            let revoked_contexts = revoke_res.unwrap().unwrap();
            match grant_res.unwrap() {
                Ok(()) => {
                    assert_eq!(revoked_contexts, vec![bc.name.clone()]);
                    assert_eq!(
                        kinds(&trail(&pool, &role, &bc).await),
                        vec![
                            AccessEventKind::AccessGranted,
                            AccessEventKind::AccessRevoked
                        ]
                    );
                }
                Err(err) => {
                    assert_eq!(err.code(), access_control::Error::RoleNotActive.code());
                    assert!(revoked_contexts.is_empty());
                    assert!(trail(&pool, &role, &bc).await.is_empty());
                }
            }
            assert!(
                db::get_active_role_access_mapping(&pool, &role.id, &bc.name)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                db::list_active_role_access_mappings_for_role(&pool, &role.id)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    });
}
