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

async fn seed_superadmin(pool: &Pool) -> Role {
    let role = Role {
        superadmin: true,
        ..seed_role(pool).await
    };
    db::update_role(pool, &role).await.unwrap();
    role
}

fn unscoped_mapping(role: &Role, bc: &BoundedContext, level: AccessLevel) -> RoleAccessMapping {
    RoleAccessMapping {
        scope: None,
        ..mapping(role, bc, level)
    }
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
        let actor = seed_superadmin(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &RoleAccessMapping {
                delegable: BTreeSet::from(["staff".to_string()]),
                ..unscoped_mapping(&actor, &bc, AccessLevel::Admin)
            },
            Some(&actor.id),
        )
        .await
        .unwrap();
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
        let actor = seed_superadmin(&pool).await;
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
        db::grant_role_access_mapping_with_trail(
            &pool,
            &unscoped_mapping(&grantor, &bc, AccessLevel::Write),
            None,
        )
        .await
        .unwrap();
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
        db::grant_role_access_mapping_with_trail(
            &pool,
            &unscoped_mapping(&grantor, &bc, AccessLevel::Write),
            None,
        )
        .await
        .unwrap();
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
        db::grant_role_access_mapping_with_trail(
            &pool,
            &unscoped_mapping(&grantor, &bc, AccessLevel::Write),
            None,
        )
        .await
        .unwrap();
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
        db::grant_role_access_mapping_with_trail(
            &pool,
            &unscoped_mapping(&sharer, &bc, AccessLevel::Write),
            None,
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
        let actor = seed_superadmin(&pool).await;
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

/// Stale-decision regression for AC1 (PLAN-7): when a target mapping is
/// revoked and replaced under another scope before the writer runs,
/// `change_mapping_capability_with_trail` must recheck the live target row,
/// reject with `grant_scope_mismatch`, leave the replacement mapping untouched,
/// and write no `CapabilityGranted` trail event.
#[test]
fn capability_grant_rechecks_replaced_target_scope() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let admin = seed_role(&pool).await;
        let target = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;

        let mut admin_mapping = mapping(&admin, &bc, AccessLevel::Admin);
        admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&admin.id))
            .await
            .unwrap();

        let initial_target = mapping(&target, &bc, AccessLevel::Write);
        db::grant_role_access_mapping_with_trail(&pool, &initial_target, Some(&admin.id))
            .await
            .unwrap();

        // Replace the target grant under a different owner scope before the writer runs.
        db::revoke_role_access_mapping_with_trail(&pool, &target.id, &bc.name, now(), &admin.id)
            .await
            .unwrap();
        let replaced_target = RoleAccessMapping {
            scope: Some("tenant-b".into()),
            ..mapping(&target, &bc, AccessLevel::Write)
        };
        db::grant_role_access_mapping_with_trail(&pool, &replaced_target, Some(&admin.id))
            .await
            .unwrap();
        let trail_before = trail(&pool, &target, &bc).await;

        let err = db::change_mapping_capability_with_trail(
            &pool, &target.id, &bc.name, "staff", true, &admin.id, true,
        )
        .await
        .expect_err("replaced target scope must refuse capability grant");
        assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());

        let stored = db::get_active_role_access_mapping(&pool, &target.id, &bc.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.scope.as_deref(), Some("tenant-b"));
        assert!(stored.capabilities.is_empty());

        let trail_after = trail(&pool, &target, &bc).await;
        assert_eq!(trail_after.len(), trail_before.len());
        assert!(!kinds(&trail_after).contains(&AccessEventKind::CapabilityGranted));
    });
}

/// Stale-decision regression for AC1 revoke path (PLAN-7): when a target
/// mapping holding `"staff"` is revoked and replaced under another scope
/// before the writer runs, `change_mapping_capability_with_trail` must reject
/// with `grant_scope_mismatch`, keep `"staff"` on the replacement mapping, and
/// write no `CapabilityRevoked` trail event.
#[test]
fn capability_revoke_rechecks_replaced_target_scope() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let admin = seed_role(&pool).await;
        let target = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;

        let mut admin_mapping = mapping(&admin, &bc, AccessLevel::Admin);
        admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&admin.id))
            .await
            .unwrap();

        let mut initial_target = mapping(&target, &bc, AccessLevel::Write);
        initial_target.capabilities = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &initial_target, Some(&admin.id))
            .await
            .unwrap();

        // Replace the target grant under a different owner scope while still holding "staff".
        db::revoke_role_access_mapping_with_trail(&pool, &target.id, &bc.name, now(), &admin.id)
            .await
            .unwrap();
        let mut replaced_target = RoleAccessMapping {
            scope: Some("tenant-b".into()),
            ..mapping(&target, &bc, AccessLevel::Write)
        };
        replaced_target.capabilities = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &replaced_target, Some(&admin.id))
            .await
            .unwrap();
        let trail_before = trail(&pool, &target, &bc).await;

        let err = db::change_mapping_capability_with_trail(
            &pool, &target.id, &bc.name, "staff", false, &admin.id, true,
        )
        .await
        .expect_err("replaced target scope must refuse capability revoke");
        assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());

        let stored = db::get_active_role_access_mapping(&pool, &target.id, &bc.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.scope.as_deref(), Some("tenant-b"));
        assert!(stored.capabilities.contains("staff"));

        let trail_after = trail(&pool, &target, &bc).await;
        assert_eq!(trail_after.len(), trail_before.len());
        assert!(!kinds(&trail_after).contains(&AccessEventKind::CapabilityRevoked));
    });
}

/// Stale-decision regression for AC1 actor authority (PLAN-7): narrowing,
/// revoking, or lowering `delegable` on the acting admin mapping before
/// `change_mapping_capability_with_trail` runs must refuse the mutation
/// without touching target capabilities or writing trail events.
#[test]
fn capability_changes_recheck_admin_authority() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };

        // Case 1: actor scope narrowed from tenant-a to tenant-b.
        {
            let admin = seed_role(&pool).await;
            let target = seed_role(&pool).await;
            let bc = seed_bounded_context(&pool).await;
            let mut admin_mapping = mapping(&admin, &bc, AccessLevel::Admin);
            admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
            db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&admin.id))
                .await
                .unwrap();
            db::grant_role_access_mapping_with_trail(
                &pool,
                &mapping(&target, &bc, AccessLevel::Write),
                Some(&admin.id),
            )
            .await
            .unwrap();

            db::revoke_role_access_mapping_with_trail(&pool, &admin.id, &bc.name, now(), &admin.id)
                .await
                .unwrap();
            let narrowed = RoleAccessMapping {
                scope: Some("tenant-b".into()),
                ..admin_mapping
            };
            db::grant_role_access_mapping_with_trail(&pool, &narrowed, Some(&admin.id))
                .await
                .unwrap();

            let err = db::change_mapping_capability_with_trail(
                &pool, &target.id, &bc.name, "staff", true, &admin.id, true,
            )
            .await
            .expect_err("narrowed admin scope must refuse grant");
            assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());
            assert!(
                db::get_active_role_access_mapping(&pool, &target.id, &bc.name)
                    .await
                    .unwrap()
                    .unwrap()
                    .capabilities
                    .is_empty()
            );
            assert!(!kinds(&trail(&pool, &target, &bc).await)
                .contains(&AccessEventKind::CapabilityGranted));
        }

        // Case 2: actor mapping revoked.
        {
            let admin = seed_role(&pool).await;
            let target = seed_role(&pool).await;
            let bc = seed_bounded_context(&pool).await;
            let mut admin_mapping = mapping(&admin, &bc, AccessLevel::Admin);
            admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
            db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&admin.id))
                .await
                .unwrap();
            db::grant_role_access_mapping_with_trail(
                &pool,
                &mapping(&target, &bc, AccessLevel::Write),
                Some(&admin.id),
            )
            .await
            .unwrap();
            db::revoke_role_access_mapping_with_trail(&pool, &admin.id, &bc.name, now(), &admin.id)
                .await
                .unwrap();

            let err = db::change_mapping_capability_with_trail(
                &pool, &target.id, &bc.name, "staff", true, &admin.id, true,
            )
            .await
            .expect_err("revoked admin mapping must refuse grant");
            assert_eq!(err.code(), access_control::Error::GrantNotActive.code());
            assert!(
                db::get_active_role_access_mapping(&pool, &target.id, &bc.name)
                    .await
                    .unwrap()
                    .unwrap()
                    .capabilities
                    .is_empty()
            );
            assert!(!kinds(&trail(&pool, &target, &bc).await)
                .contains(&AccessEventKind::CapabilityGranted));
        }

        // Case 3: actor's delegable set lowered before grant and revoke.
        {
            let admin = seed_role(&pool).await;
            let target = seed_role(&pool).await;
            let bc = seed_bounded_context(&pool).await;
            let mut admin_mapping = mapping(&admin, &bc, AccessLevel::Admin);
            admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
            db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&admin.id))
                .await
                .unwrap();
            db::grant_role_access_mapping_with_trail(
                &pool,
                &mapping(&target, &bc, AccessLevel::Write),
                Some(&admin.id),
            )
            .await
            .unwrap();
            db::set_mapping_delegable_with_trail(
                &pool,
                &admin.id,
                &bc.name,
                &BTreeSet::new(),
                &admin.id,
            )
            .await
            .unwrap();

            let err = db::change_mapping_capability_with_trail(
                &pool, &target.id, &bc.name, "staff", true, &admin.id, true,
            )
            .await
            .expect_err("lowered delegable must refuse grant");
            assert_eq!(
                err.code(),
                access_control::Error::CapabilityNotDelegable.code()
            );
            assert!(
                db::get_active_role_access_mapping(&pool, &target.id, &bc.name)
                    .await
                    .unwrap()
                    .unwrap()
                    .capabilities
                    .is_empty()
            );
            assert!(!kinds(&trail(&pool, &target, &bc).await)
                .contains(&AccessEventKind::CapabilityGranted));
        }
    });
}

/// Stale-decision regression for AC2 (PLAN-7): when a grantor's active mapping
/// is revoked and replaced with a narrower scope before
/// `grant_private_field_access_with_trail` runs, named event, named command,
/// and blanket shares must all fail with `grant_scope_mismatch`, persisting no
/// grant rows and recording no `PrivateFieldAccessGranted` trail events.
#[test]
fn private_field_grants_recheck_concurrent_narrowing() {
    use skilj_core::event_store::{Command, CommandType, Event, EventType};
    use skilj_core::shared::{Metadata, PrivateField, PrivateFieldKind, Tag, TagMapping};

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let grantor = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;

        let schema = r#"{"type":"object","properties":{"company_id":{"type":"string"},"note":{"type":"string"}}}"#;
        let tag_mappings = vec![TagMapping {
            key: "company".into(),
            field: "company_id".into(),
            blind: false,
        }];
        let private_fields = vec![PrivateField {
            field: "note".into(),
            kind: PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }];
        let et = EventType {
            bounded_context: bc.clone(),
            name: "CaseNoteAdded".into(),
            schema: schema.into(),
            schema_version: 1,
            tag_mappings: tag_mappings.clone(),
            owner_tag_key: Some("company".into()),
            sensitive_fields: Vec::new(),
            private_fields: private_fields.clone(),
            blob_fields: Vec::new(),
            external_creation_allowed: false,
            direct_creation_allowed: true,
            system_triggered_allowed: false,
            system_triggered_schedule: None,
            missed_occurrence_policy: None,
            schedule_position: None,
            last_fired_at: None,
            event_read_allowed: true,
        };
        let ct = CommandType {
            bounded_context: bc.clone(),
            name: "AddCaseNote".into(),
            schema: schema.into(),
            schema_version: 1,
            tag_mappings,
            owner_tag_key: Some("company".into()),
            sensitive_fields: Vec::new(),
            private_fields,
            blob_fields: Vec::new(),
            rest_trigger_allowed: false,
        };
        db::upsert_event_type(&pool, &et).await.unwrap();
        db::upsert_command_type(&pool, &ct).await.unwrap();

        let payload = r#"{"company_id":"tenant-a","note":"secret"}"#;
        let tags = vec![Tag {
            key: "company".into(),
            value: Some("tenant-a".into()),
        }];
        let cmd = Command {
            id: generate_token_id(),
            bounded_context: bc.clone(),
            command_type: ct.clone(),
            payload: payload.into(),
            metadata: Metadata {
                r#type: ct.name.clone(),
                version: 1,
                client_id: grantor.id.clone(),
                created_at: now(),
                correlation_id: None,
                causation_id: None,
            },
            encryption_keys: Vec::new(),
            consistency_tags: tags.clone(),
            consistency_query: Vec::new(),
            consistency_boundary: None,
        };
        let mut tx = pool.begin().await.unwrap();
        let seq = db::next_sequence(&mut *tx, &bc.name).await.unwrap();
        let cmd_row_id = db::insert_command(&mut tx, &cmd, &[]).await.unwrap();
        let ev = Event {
            bounded_context: bc.clone(),
            event_type: et,
            payload: payload.into(),
            metadata: Metadata {
                r#type: "CaseNoteAdded".into(),
                version: 1,
                client_id: grantor.id.clone(),
                created_at: now(),
                correlation_id: None,
                causation_id: None,
            },
            sequence: seq,
            tags,
            encryption_keys: Vec::new(),
            origin: EventOrigin::CommandTriggered {
                command: Box::new(cmd.clone()),
            },
        };
        db::insert_event(&mut *tx, &ev, Some(cmd_row_id))
            .await
            .unwrap();
        db::commit(tx).await.unwrap();

        // Grantor starts unscoped, then is narrowed to tenant-b before the writer runs.
        let unscoped = RoleAccessMapping {
            scope: None,
            ..mapping(&grantor, &bc, AccessLevel::Write)
        };
        db::grant_role_access_mapping_with_trail(&pool, &unscoped, Some(&grantor.id))
            .await
            .unwrap();
        db::revoke_role_access_mapping_with_trail(&pool, &grantor.id, &bc.name, now(), &grantor.id)
            .await
            .unwrap();
        let narrowed = RoleAccessMapping {
            scope: Some("tenant-b".into()),
            ..mapping(&grantor, &bc, AccessLevel::Write)
        };
        db::grant_role_access_mapping_with_trail(&pool, &narrowed, Some(&grantor.id))
            .await
            .unwrap();

        let attempts = [
            PrivateFieldGrant {
                event_sequence: Some(ev.sequence),
                ..blanket_grant(&grantor, &grantee, &bc)
            },
            PrivateFieldGrant {
                command_id: Some(cmd.id.clone()),
                ..blanket_grant(&grantor, &grantee, &bc)
            },
            PrivateFieldGrant {
                field: Some("note".into()),
                ..blanket_grant(&grantor, &grantee, &bc)
            },
            blanket_grant(&grantor, &grantee, &bc),
        ];

        for grant in &attempts {
            let err = db::grant_private_field_access_with_trail(&pool, grant)
                .await
                .expect_err("narrowed grantor must refuse stale private-field share");
            assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());
            assert!(db::get_private_field_grant(&pool, &bc.name, &grant.id)
                .await
                .unwrap()
                .is_none());
            assert!(private_field_events(&pool, &grant.id).await.is_empty());
        }
        assert!(db::list_private_field_grants_for_context(&pool, &bc.name)
            .await
            .unwrap()
            .is_empty());
    });
}

// ---------------------------------------------------------------------
// Deterministic role-lock races, actor lock-mode check, deadlock tests,
// and ignored throughput guard (skilj-335).
// ---------------------------------------------------------------------

async fn seed_owned_event_and_command(
    pool: &Pool,
    bc: &BoundedContext,
    creator: &Role,
    company: &str,
) -> (
    skilj_core::event_store::Event,
    skilj_core::event_store::Command,
) {
    use skilj_core::event_store::{Command, CommandType, Event, EventType};
    use skilj_core::shared::{Metadata, PrivateField, PrivateFieldKind, Tag, TagMapping};

    let schema = r#"{"type":"object","properties":{"company_id":{"type":"string"},"note":{"type":"string"}}}"#;
    let tag_mappings = vec![TagMapping {
        key: "company".into(),
        field: "company_id".into(),
        blind: false,
    }];
    let private_fields = vec![PrivateField {
        field: "note".into(),
        kind: PrivateFieldKind::Own,
        capability: None,
        addressee_field: None,
    }];
    let et = EventType {
        bounded_context: bc.clone(),
        name: "CaseNoteAdded".into(),
        schema: schema.into(),
        schema_version: 1,
        tag_mappings: tag_mappings.clone(),
        owner_tag_key: Some("company".into()),
        sensitive_fields: Vec::new(),
        private_fields: private_fields.clone(),
        blob_fields: Vec::new(),
        external_creation_allowed: false,
        direct_creation_allowed: true,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: true,
    };
    let ct = CommandType {
        bounded_context: bc.clone(),
        name: "AddCaseNote".into(),
        schema: schema.into(),
        schema_version: 1,
        tag_mappings,
        owner_tag_key: Some("company".into()),
        sensitive_fields: Vec::new(),
        private_fields,
        blob_fields: Vec::new(),
        rest_trigger_allowed: false,
    };
    db::upsert_event_type(pool, &et).await.unwrap();
    db::upsert_command_type(pool, &ct).await.unwrap();

    let payload = format!(r#"{{"company_id":"{company}","note":"secret"}}"#);
    let tags = vec![Tag {
        key: "company".into(),
        value: Some(company.into()),
    }];
    let cmd = Command {
        id: generate_token_id(),
        bounded_context: bc.clone(),
        command_type: ct,
        payload: payload.clone(),
        metadata: Metadata {
            r#type: "AddCaseNote".into(),
            version: 1,
            client_id: creator.id.clone(),
            created_at: now(),
            correlation_id: None,
            causation_id: None,
        },
        encryption_keys: Vec::new(),
        consistency_tags: tags.clone(),
        consistency_query: Vec::new(),
        consistency_boundary: None,
    };
    let mut tx = pool.begin().await.unwrap();
    let seq = db::next_sequence(&mut *tx, &bc.name).await.unwrap();
    let cmd_row_id = db::insert_command(&mut tx, &cmd, &[]).await.unwrap();
    let ev = Event {
        bounded_context: bc.clone(),
        event_type: et,
        payload,
        metadata: Metadata {
            r#type: "CaseNoteAdded".into(),
            version: 1,
            client_id: creator.id.clone(),
            created_at: now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence: seq,
        tags,
        encryption_keys: Vec::new(),
        origin: EventOrigin::CommandTriggered {
            command: Box::new(cmd.clone()),
        },
    };
    db::insert_event(&mut *tx, &ev, Some(cmd_row_id))
        .await
        .unwrap();
    db::commit(tx).await.unwrap();
    (ev, cmd)
}

fn scoped_mapping(
    role: &Role,
    bc: &BoundedContext,
    level: AccessLevel,
    scope: Option<&str>,
) -> RoleAccessMapping {
    RoleAccessMapping {
        scope: scope.map(str::to_string),
        ..mapping(role, bc, level)
    }
}

#[test]
fn capability_grant_race_rechecks_replaced_target_scope() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let admin = seed_role(&pool).await;
        let target = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;

        let mut admin_mapping = scoped_mapping(&admin, &bc, AccessLevel::Admin, Some("tenant-a"));
        admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&admin.id))
            .await
            .unwrap();
        db::grant_role_access_mapping_with_trail(
            &pool,
            &scoped_mapping(&target, &bc, AccessLevel::Write, Some("tenant-a")),
            Some(&admin.id),
        )
        .await
        .unwrap();

        let (blocker_pool, _) = single_connection_pool(&pool).await;
        let (writer_pool, writer_pid) = single_connection_pool(&pool).await;
        let mut blocker_tx = blocker_pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM roles WHERE id = $1 FOR UPDATE")
            .bind(&target.id)
            .fetch_one(&mut *blocker_tx)
            .await
            .unwrap();

        let (target_id, bc_name, admin_id) = (target.id.clone(), bc.name.clone(), admin.id.clone());
        let writer = tokio::spawn(async move {
            db::change_mapping_capability_checked_with_trail(
                &writer_pool,
                &target_id,
                &bc_name,
                "staff",
                true,
                &admin_id,
                true,
            )
            .await
        });

        wait_until_pid_blocked_on_lock(&pool, writer_pid, "%FROM roles WHERE id = ANY%").await;

        assert!(db::revoke_active_role_access_mapping(
            &mut *blocker_tx,
            &target.id,
            &bc.name,
            now()
        )
        .await
        .unwrap());
        db::insert_role_access_mapping(
            &mut *blocker_tx,
            &scoped_mapping(&target, &bc, AccessLevel::Write, Some("tenant-b")),
        )
        .await
        .unwrap();
        db::commit(blocker_tx).await.unwrap();

        let err = writer
            .await
            .unwrap()
            .expect_err("writer blocked on role lock must recheck replaced target scope");
        assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());

        let stored = db::get_active_role_access_mapping(&pool, &target.id, &bc.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.scope.as_deref(), Some("tenant-b"));
        assert!(stored.capabilities.is_empty());
        assert!(
            !kinds(&trail(&pool, &target, &bc).await).contains(&AccessEventKind::CapabilityGranted)
        );
    });
}

#[test]
fn capability_revoke_race_rechecks_replaced_target_scope() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let admin = seed_role(&pool).await;
        let target = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;

        let mut admin_mapping = scoped_mapping(&admin, &bc, AccessLevel::Admin, Some("tenant-a"));
        admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&admin.id))
            .await
            .unwrap();
        let mut initial_target = scoped_mapping(&target, &bc, AccessLevel::Write, Some("tenant-a"));
        initial_target.capabilities = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &initial_target, Some(&admin.id))
            .await
            .unwrap();

        let (blocker_pool, _) = single_connection_pool(&pool).await;
        let (writer_pool, writer_pid) = single_connection_pool(&pool).await;
        let mut blocker_tx = blocker_pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM roles WHERE id = $1 FOR UPDATE")
            .bind(&target.id)
            .fetch_one(&mut *blocker_tx)
            .await
            .unwrap();

        let (target_id, bc_name, admin_id) = (target.id.clone(), bc.name.clone(), admin.id.clone());
        let writer = tokio::spawn(async move {
            db::change_mapping_capability_checked_with_trail(
                &writer_pool,
                &target_id,
                &bc_name,
                "staff",
                false,
                &admin_id,
                true,
            )
            .await
        });

        wait_until_pid_blocked_on_lock(&pool, writer_pid, "%FROM roles WHERE id = ANY%").await;

        assert!(db::revoke_active_role_access_mapping(
            &mut *blocker_tx,
            &target.id,
            &bc.name,
            now()
        )
        .await
        .unwrap());
        let mut replaced = scoped_mapping(&target, &bc, AccessLevel::Write, Some("tenant-b"));
        replaced.capabilities = BTreeSet::from(["staff".to_string()]);
        db::insert_role_access_mapping(&mut *blocker_tx, &replaced)
            .await
            .unwrap();
        db::commit(blocker_tx).await.unwrap();

        let err = writer
            .await
            .unwrap()
            .expect_err("revoke blocked on role lock must recheck replaced target scope");
        assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());

        let stored = db::get_active_role_access_mapping(&pool, &target.id, &bc.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.scope.as_deref(), Some("tenant-b"));
        assert!(stored.capabilities.contains("staff"));
        assert!(
            !kinds(&trail(&pool, &target, &bc).await).contains(&AccessEventKind::CapabilityRevoked)
        );
    });
}

#[test]
fn capability_race_rechecks_narrowed_admin_authority() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let admin = seed_role(&pool).await;
        let target = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;

        let mut admin_mapping = scoped_mapping(&admin, &bc, AccessLevel::Admin, Some("tenant-a"));
        admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&admin.id))
            .await
            .unwrap();
        db::grant_role_access_mapping_with_trail(
            &pool,
            &scoped_mapping(&target, &bc, AccessLevel::Write, Some("tenant-a")),
            Some(&admin.id),
        )
        .await
        .unwrap();

        let (blocker_pool, _) = single_connection_pool(&pool).await;
        let (writer_pool, writer_pid) = single_connection_pool(&pool).await;
        let mut blocker_tx = blocker_pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM roles WHERE id = $1 FOR UPDATE")
            .bind(&admin.id)
            .fetch_one(&mut *blocker_tx)
            .await
            .unwrap();

        let (target_id, bc_name, admin_id) = (target.id.clone(), bc.name.clone(), admin.id.clone());
        let writer = tokio::spawn(async move {
            db::change_mapping_capability_checked_with_trail(
                &writer_pool,
                &target_id,
                &bc_name,
                "staff",
                true,
                &admin_id,
                true,
            )
            .await
        });

        wait_until_pid_blocked_on_lock(&pool, writer_pid, "%FROM roles WHERE id = ANY%").await;

        assert!(db::revoke_active_role_access_mapping(
            &mut *blocker_tx,
            &admin.id,
            &bc.name,
            now()
        )
        .await
        .unwrap());
        let mut narrowed = scoped_mapping(&admin, &bc, AccessLevel::Admin, Some("tenant-b"));
        narrowed.delegable = BTreeSet::from(["staff".to_string()]);
        db::insert_role_access_mapping(&mut *blocker_tx, &narrowed)
            .await
            .unwrap();
        db::commit(blocker_tx).await.unwrap();

        let err = writer
            .await
            .unwrap()
            .expect_err("writer blocked on admin role lock must recheck narrowed authority");
        assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());
        assert!(
            db::get_active_role_access_mapping(&pool, &target.id, &bc.name)
                .await
                .unwrap()
                .unwrap()
                .capabilities
                .is_empty()
        );
        assert!(
            !kinds(&trail(&pool, &target, &bc).await).contains(&AccessEventKind::CapabilityGranted)
        );
    });
}

/// Polls PostgreSQL's `pg_blocking_pids` over a dedicated `observer` pool so
/// tests both verify the exact blocking backend PID (CONC-12) and never starve
/// behind parallel trail writers competing for the shared test pool (CONC-13).
async fn wait_until_pid_blocked_by(
    observer: &Pool,
    blocker_pid: i32,
    blocked_pid: i32,
    label: &str,
) {
    for attempt in 0.. {
        let (is_blocked,): (bool,) = sqlx::query_as("SELECT $1 = ANY(pg_blocking_pids($2))")
            .bind(blocker_pid)
            .bind(blocked_pid)
            .fetch_one(observer)
            .await
            .unwrap();
        if is_blocked {
            return;
        }
        assert!(
            attempt < 1500,
            "{label}: backend {blocked_pid} was not blocked by pid {blocker_pid}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Transitive variant of [`wait_until_pid_blocked_by`] for shared `admin.sequence`
/// contention where an unrelated parallel trail writer may queue behind
/// `blocker_pid` ahead of `blocked_pid` (CODE-21 / CONC-15). Mapping and type
/// lock checks continue to use direct [`wait_until_pid_blocked_by`] (CONC-12).
async fn wait_until_pid_transitively_blocked_by(
    observer: &Pool,
    blocker_pid: i32,
    blocked_pid: i32,
    label: &str,
) {
    for attempt in 0.. {
        let (is_blocked,): (bool,) = sqlx::query_as(
            "WITH RECURSIVE blockers(pid, depth) AS ( \
                 SELECT unnest(pg_blocking_pids($2)), 1 \
                 UNION \
                 SELECT unnest(pg_blocking_pids(b.pid)), b.depth + 1 \
                 FROM blockers b \
                 WHERE b.depth < 16 \
             ) \
             SELECT $1 = ANY(SELECT pid FROM blockers)",
        )
        .bind(blocker_pid)
        .bind(blocked_pid)
        .fetch_one(observer)
        .await
        .unwrap();
        if is_blocked {
            return;
        }
        assert!(
            attempt < 1500,
            "{label}: backend {blocked_pid} was not transitively blocked by pid {blocker_pid}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Regression for CONC-1: concurrent `grantCapability` calls by the same
/// admin targeting distinct roles lock the actor mapping `FOR SHARE OF m`
/// (not `FOR UPDATE OF m`), so a second delegation completes even while the
/// first holds `FOR SHARE OF m` on the actor row and waits on its target row.
#[test]
fn same_admin_capability_grants_do_not_block_on_actor_mapping() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let superadmin = seed_superadmin(&pool).await;
        let mut roles = vec![
            seed_role(&pool).await,
            seed_role(&pool).await,
            seed_role(&pool).await,
        ];
        roles.sort_by(|a, b| a.id.cmp(&b.id));
        let target_2 = roles.pop().unwrap();
        let target_1 = roles.pop().unwrap();
        let admin = roles.pop().unwrap();
        assert!(admin.id < target_1.id && admin.id < target_2.id);

        let bc = seed_bounded_context(&pool).await;
        let mut admin_mapping = scoped_mapping(&admin, &bc, AccessLevel::Admin, Some("tenant-a"));
        admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&admin.id))
            .await
            .unwrap();
        for target in [&target_1, &target_2] {
            db::grant_role_access_mapping_with_trail(
                &pool,
                &scoped_mapping(target, &bc, AccessLevel::Write, Some("tenant-a")),
                Some(&admin.id),
            )
            .await
            .unwrap();
        }

        let (observer_pool, _) = single_connection_pool(&pool).await;
        let (blocker_pool, blocker_pid) = single_connection_pool(&pool).await;
        let (writer_1_pool, writer_1_pid) = single_connection_pool(&pool).await;
        let mut blocker_tx = blocker_pool.begin().await.unwrap();
        sqlx::query(
            "SELECT role_id FROM role_access_mappings \
             WHERE role_id = $1 AND bounded_context = $2 AND status = 'active' FOR UPDATE",
        )
        .bind(&target_1.id)
        .bind(&bc.name)
        .fetch_one(&mut *blocker_tx)
        .await
        .unwrap();

        let (t1_id, bc1, a1) = (target_1.id.clone(), bc.name.clone(), admin.id.clone());
        let writer_1 = tokio::spawn(async move {
            let res = db::change_mapping_capability_checked_with_trail(
                &writer_1_pool,
                &t1_id,
                &bc1,
                "staff",
                true,
                &a1,
                true,
            )
            .await;
            writer_1_pool.close().await;
            res
        });

        // Writer 1 already holds FOR SHARE OF m on admin (smaller id) and is blocked on target_1.
        wait_until_pid_blocked_by(
            &observer_pool,
            blocker_pid,
            writer_1_pid,
            "writer_1 waiting on target_1 row lock",
        )
        .await;

        // Writer 2 shares the same admin and targets target_2; it must complete immediately.
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            db::change_mapping_capability_checked_with_trail(
                &pool,
                &target_2.id,
                &bc.name,
                "staff",
                true,
                &admin.id,
                true,
            ),
        )
        .await
        .expect("second delegation by same admin blocked on actor mapping row")
        .unwrap();

        // Revert-sensitivity check (CODE-15 / CONC-12): while writer_1 is still waiting on
        // target_1, it must hold `FOR SHARE OF m` on admin's active mapping row so
        // `writer_1_pid` specifically appears in `pg_blocking_pids(delegable_pid)`.
        let (delegable_pool, delegable_pid) = single_connection_pool(&pool).await;
        let (del_admin_id, del_bc, del_root_id) =
            (admin.id.clone(), bc.name.clone(), superadmin.id.clone());
        let delegable_task = tokio::spawn(async move {
            let next = BTreeSet::from(["staff".to_string(), "extra".to_string()]);
            let res = db::set_mapping_delegable_with_trail(
                &delegable_pool,
                &del_admin_id,
                &del_bc,
                &next,
                &del_root_id,
            )
            .await;
            delegable_pool.close().await;
            res
        });
        wait_until_pid_blocked_by(
            &observer_pool,
            writer_1_pid,
            delegable_pid,
            "set_mapping_delegable_with_trail waiting on admin's FOR SHARE OF m lock",
        )
        .await;

        db::commit(blocker_tx).await.unwrap();
        blocker_pool.close().await;
        observer_pool.close().await;
        writer_1.await.unwrap().unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(10), delegable_task)
                .await
                .expect("delegable update must finish after writer_1 commits")
                .unwrap()
                .unwrap()
        );

        for target in [&target_1, &target_2] {
            let stored = db::get_active_role_access_mapping(&pool, &target.id, &bc.name)
                .await
                .unwrap()
                .unwrap();
            assert!(stored.capabilities.contains("staff"));
            assert!(kinds(&trail(&pool, target, &bc).await)
                .contains(&AccessEventKind::CapabilityGranted));
        }
    });
}

#[test]
fn private_field_grant_race_rechecks_narrowed_grantor() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let grantor = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        let (ev, cmd) = seed_owned_event_and_command(&pool, &bc, &grantor, "tenant-a").await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &unscoped_mapping(&grantor, &bc, AccessLevel::Write),
            None,
        )
        .await
        .unwrap();

        let (blocker_pool, _) = single_connection_pool(&pool).await;
        let (writer_pool, writer_pid) = single_connection_pool(&pool).await;
        let mut blocker_tx = blocker_pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM roles WHERE id = $1 FOR UPDATE")
            .bind(&grantor.id)
            .fetch_one(&mut *blocker_tx)
            .await
            .unwrap();

        let grant = PrivateFieldGrant {
            event_sequence: Some(ev.sequence),
            field: Some("note".into()),
            ..blanket_grant(&grantor, &grantee, &bc)
        };
        let grant_id = grant.id.clone();
        let writer = tokio::spawn(async move {
            db::grant_private_field_access_with_trail(&writer_pool, &grant).await
        });

        wait_until_pid_blocked_on_lock(&pool, writer_pid, "%FROM roles WHERE id = ANY%").await;

        assert!(db::revoke_active_role_access_mapping(
            &mut *blocker_tx,
            &grantor.id,
            &bc.name,
            now()
        )
        .await
        .unwrap());
        db::insert_role_access_mapping(
            &mut *blocker_tx,
            &scoped_mapping(&grantor, &bc, AccessLevel::Write, Some("tenant-b")),
        )
        .await
        .unwrap();
        db::commit(blocker_tx).await.unwrap();

        let err = writer
            .await
            .unwrap()
            .expect_err("private-field writer must recheck grantor scope after role lock");
        assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());
        assert!(db::get_private_field_grant(&pool, &bc.name, &grant_id)
            .await
            .unwrap()
            .is_none());
        assert!(private_field_events(&pool, &grant_id).await.is_empty());

        for extra in [
            PrivateFieldGrant {
                command_id: Some(cmd.id.clone()),
                field: Some("note".into()),
                ..blanket_grant(&grantor, &grantee, &bc)
            },
            blanket_grant(&grantor, &grantee, &bc),
        ] {
            let err = db::grant_private_field_access_with_trail(&pool, &extra)
                .await
                .unwrap_err();
            assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());
            assert!(private_field_events(&pool, &extra.id).await.is_empty());
        }
    });
}

fn assert_expected_concurrent_capability_error(err: &skilj_core::Error, round: usize, label: &str) {
    assert!(
        matches!(
            err,
            skilj_core::Error::AccessControl(
                access_control::Error::GrantNotActive | access_control::Error::RoleNotActive
            )
        ),
        "round {round} {label} failed with unexpected error: {err:?}"
    );
}

#[test]
fn capability_writes_do_not_deadlock_with_revoke_or_delete_context() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let superadmin = seed_superadmin(&pool).await;

        // Pair A: capability grant/revoke concurrently with `revoke_role_and_mappings`.
        for round in 0..16 {
            let bc = seed_bounded_context(&pool).await;
            let admin = seed_role(&pool).await;
            let target = seed_role(&pool).await;
            let mut admin_mapping = unscoped_mapping(&admin, &bc, AccessLevel::Admin);
            admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
            db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&superadmin.id))
                .await
                .unwrap();
            db::grant_role_access_mapping_with_trail(
                &pool,
                &scoped_mapping(&target, &bc, AccessLevel::Write, Some("tenant-a")),
                Some(&superadmin.id),
            )
            .await
            .unwrap();

            let (p1, p2) = (pool.clone(), pool.clone());
            let bc1 = bc.name.clone();
            let (admin_id, target_role, root_id) =
                (admin.id.clone(), target.clone(), superadmin.id.clone());
            let cap_task = tokio::spawn(async move {
                for i in 0..6 {
                    let res = db::change_mapping_capability_with_trail(
                        &p1,
                        &target_role.id,
                        &bc1,
                        "staff",
                        i % 2 == 0,
                        &admin_id,
                        true,
                    )
                    .await;
                    if let Err(err) = res {
                        assert_expected_concurrent_capability_error(
                            &err,
                            round,
                            "capability_vs_revoke",
                        );
                    }
                }
            });
            let revoke_role = if round % 2 == 0 { target } else { admin };
            let revoked_id = revoke_role.id.clone();
            let revoke_task = tokio::spawn(async move {
                let revoked = Role {
                    status: RoleStatus::Revoked,
                    revoked_at: Some(now()),
                    ..revoke_role
                };
                db::revoke_role_and_mappings(&p2, &revoked, &root_id)
                    .await
                    .unwrap_or_else(|err| {
                        panic!("round {round} revoke_role_and_mappings failed: {err:?}")
                    });
            });

            cap_task.await.unwrap();
            revoke_task.await.unwrap();

            assert_eq!(
                db::get_role(&pool, &revoked_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                RoleStatus::Revoked
            );
            assert!(
                db::get_active_role_access_mapping(&pool, &revoked_id, &bc.name)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        // Pair B: capability grant/revoke concurrently with `hard_delete_bounded_context_with_trail`.
        // `revoke_role_and_mappings` and `hard_delete_bounded_context_with_trail` are not run
        // together because that pre-existing pair locks `roles` and `role_access_mappings`
        // in opposite orders (tracked separately outside skilj-335).
        for round in 0..16 {
            let bc = seed_bounded_context(&pool).await;
            let admin = seed_role(&pool).await;
            let target = seed_role(&pool).await;
            let mut admin_mapping = unscoped_mapping(&admin, &bc, AccessLevel::Admin);
            admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
            db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&superadmin.id))
                .await
                .unwrap();
            db::grant_role_access_mapping_with_trail(
                &pool,
                &scoped_mapping(&target, &bc, AccessLevel::Write, Some("tenant-a")),
                Some(&superadmin.id),
            )
            .await
            .unwrap();

            let (p1, p2) = (pool.clone(), pool.clone());
            let (bc1, bc2) = (bc.name.clone(), bc.name.clone());
            let (admin_id, target_id, root_id) =
                (admin.id.clone(), target.id.clone(), superadmin.id.clone());
            let cap_task = tokio::spawn(async move {
                for i in 0..6 {
                    let res = db::change_mapping_capability_with_trail(
                        &p1,
                        &target_id,
                        &bc1,
                        "staff",
                        i % 2 == 0,
                        &admin_id,
                        true,
                    )
                    .await;
                    if let Err(err) = res {
                        assert_expected_concurrent_capability_error(
                            &err,
                            round,
                            "capability_vs_delete",
                        );
                    }
                }
            });
            let del_task = tokio::spawn(async move {
                db::hard_delete_bounded_context_with_trail(&p2, &bc2, &root_id)
                    .await
                    .unwrap_or_else(|err| {
                        panic!(
                            "round {round} hard_delete_bounded_context_with_trail failed: {err:?}"
                        )
                    });
            });

            cap_task.await.unwrap();
            del_task.await.unwrap();

            assert!(db::get_bounded_context(&pool, &bc.name)
                .await
                .unwrap()
                .is_none());
        }
    });
}

/// Representative throughput guard for PLAN-6 (run explicitly with `--ignored --nocapture`).
#[test]
#[ignore = "throughput guard benchmark; run explicitly with --ignored --nocapture"]
fn scoped_access_throughput_guard() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let admin = seed_role(&pool).await;
        let grantor = seed_role(&pool).await;
        let mut admin_mapping = scoped_mapping(&admin, &bc, AccessLevel::Admin, Some("tenant-0"));
        admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, None)
            .await
            .unwrap();
        db::grant_role_access_mapping_with_trail(
            &pool,
            &scoped_mapping(&grantor, &bc, AccessLevel::Write, Some("tenant-0")),
            None,
        )
        .await
        .unwrap();
        let (ev, large_cmd) = seed_owned_event_and_command(&pool, &bc, &grantor, "tenant-0").await;
        // Inflate BOTH the named event's payload and the originating/named
        // command's payload to ~256 KiB (CONC-10 / CONC-16) so sharing Own-only
        // fields exercises conditional payload elision without transferring
        // either large payload under role, mapping, and type locks.
        let large_payload = format!(
            r#"{{"company_id":"tenant-0","note":"secret","blob":"{}"}}"#,
            "x".repeat(256 * 1024)
        );
        let schema_ident = format!("\"bc_{}\"", bc.name);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema_ident}.commands SET payload = $1 WHERE external_id = $2"
        )))
        .bind(&large_payload)
        .bind(&large_cmd.id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema_ident}.events SET payload = $1 WHERE sequence = $2"
        )))
        .bind(&large_payload)
        .bind(ev.sequence)
        .execute(&pool)
        .await
        .unwrap();

        let mut same_scope_targets = Vec::new();
        for i in 0..60 {
            let role = seed_role(&pool).await;
            let scope = format!("tenant-{}", i % 3);
            db::grant_role_access_mapping_with_trail(
                &pool,
                &scoped_mapping(&role, &bc, AccessLevel::Write, Some(&scope)),
                None,
            )
            .await
            .unwrap();
            if i % 3 == 0 {
                same_scope_targets.push(role);
            }
        }

        let start_cap = std::time::Instant::now();
        let mut cap_tasks = Vec::new();
        for target in &same_scope_targets {
            let (p, bc_name, admin_id, target_id) = (
                pool.clone(),
                bc.name.clone(),
                admin.id.clone(),
                target.id.clone(),
            );
            cap_tasks.push(tokio::spawn(async move {
                db::change_mapping_capability_checked_with_trail(
                    &p, &target_id, &bc_name, "staff", true, &admin_id, true,
                )
                .await
                .unwrap();
            }));
        }
        for task in cap_tasks {
            task.await.unwrap();
        }
        let cap_elapsed = start_cap.elapsed();

        let start_share = std::time::Instant::now();
        let mut share_tasks = Vec::new();
        for target in &same_scope_targets {
            let (p, g) = (
                pool.clone(),
                PrivateFieldGrant {
                    event_sequence: Some(ev.sequence),
                    field: Some("note".into()),
                    ..blanket_grant(&grantor, target, &bc)
                },
            );
            share_tasks.push(tokio::spawn(async move {
                db::grant_private_field_access_with_trail(&p, &g)
                    .await
                    .unwrap();
            }));
            let (p2, g2) = (
                pool.clone(),
                PrivateFieldGrant {
                    command_id: Some(large_cmd.id.clone()),
                    field: Some("note".into()),
                    ..blanket_grant(&grantor, target, &bc)
                },
            );
            share_tasks.push(tokio::spawn(async move {
                db::grant_private_field_access_with_trail(&p2, &g2)
                    .await
                    .unwrap();
            }));
        }
        for task in share_tasks {
            task.await.unwrap();
        }
        let share_elapsed = start_share.elapsed();

        let start_list = std::time::Instant::now();
        let mut list_tasks = Vec::new();
        for _ in 0..20 {
            let (p, bc_name, admin_id, grantor_id) = (
                pool.clone(),
                bc.name.clone(),
                admin.id.clone(),
                grantor.id.clone(),
            );
            list_tasks.push(tokio::spawn(async move {
                let (_, del_mappings) =
                    db::list_capability_delegation_snapshot(&p, &admin_id, &bc_name)
                        .await
                        .unwrap();
                assert_eq!(del_mappings.len(), 22);
                let pf = db::list_private_field_grants_snapshot(&p, &grantor_id, &bc_name, None)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(pf.len(), 40);
            }));
        }
        for task in list_tasks {
            task.await.unwrap();
        }
        let list_elapsed = start_list.elapsed();

        let start_render = std::time::Instant::now();
        let mut render_tasks = Vec::new();
        for target in &same_scope_targets {
            let (p, bc_name, grantee) = (pool.clone(), bc.name.clone(), target.clone());
            render_tasks.push(tokio::spawn(async move {
                let grants =
                    db::list_active_private_field_grants_for_grantee(&p, &bc_name, &grantee)
                        .await
                        .unwrap();
                assert_eq!(grants.len(), 2);
                let mappings = db::list_role_access_mappings(&p).await.unwrap();
                assert!(!mappings.is_empty());
            }));
        }
        for task in render_tasks {
            task.await.unwrap();
        }
        let render_elapsed = start_render.elapsed();

        println!(
            "scoped_access_throughput_guard: caps={} in {:?}, shares={} in {:?}, listings=40 in {:?}, render_and_mappings={} in {:?}",
            same_scope_targets.len(),
            cap_elapsed,
            same_scope_targets.len() * 2,
            share_elapsed,
            list_elapsed,
            same_scope_targets.len() * 2,
            render_elapsed
        );
    });
}

/// Regression for CODE-4: missing or concurrently deleted bounded contexts
/// map `RowNotFound` from `lock_context_generation` to domain errors instead
/// of `Error::Database(RowNotFound)`, while preserving `require_active_superadmin`
/// checks on the `!via_admin` path and `Ok(false)` on the bool API for an
/// active superadmin.
#[test]
fn missing_or_deleted_context_maps_to_domain_errors_on_capability_and_private_field_writes() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let superadmin = seed_superadmin(&pool).await;
        let admin = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;

        let bc = seed_bounded_context(&pool).await;
        db::hard_delete_bounded_context_with_trail(&pool, &bc.name, &superadmin.id)
            .await
            .unwrap();

        let err = db::change_mapping_capability_checked_with_trail(
            &pool,
            &grantee.id,
            &bc.name,
            "staff",
            true,
            &admin.id,
            true,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            skilj_core::Error::AccessControl(access_control::Error::GrantNotActive)
        ));

        let err = db::change_mapping_capability_with_trail(
            &pool,
            &grantee.id,
            &bc.name,
            "staff",
            true,
            &admin.id,
            false,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            skilj_core::Error::AccessControl(access_control::Error::NotSuperadmin)
        ));

        let missing_actor = generate_token_id();
        let err = db::change_mapping_capability_with_trail(
            &pool,
            &grantee.id,
            &bc.name,
            "staff",
            true,
            &missing_actor,
            false,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            skilj_core::Error::AccessControl(access_control::Error::RoleNotActive)
        ));

        assert!(!db::change_mapping_capability_with_trail(
            &pool,
            &grantee.id,
            &bc.name,
            "staff",
            true,
            &superadmin.id,
            false,
        )
        .await
        .unwrap());

        let err = db::change_mapping_capability_checked_with_trail(
            &pool,
            &grantee.id,
            &bc.name,
            "staff",
            true,
            &superadmin.id,
            false,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            skilj_core::Error::AccessControl(access_control::Error::GrantNotActive)
        ));

        let grant = blanket_grant(&admin, &grantee, &bc);
        let err = db::grant_private_field_access_with_trail(&pool, &grant)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            skilj_core::Error::AccessControl(access_control::Error::GrantNotActive)
        ));

        // CONC-4: when the context is absent on the `!via_admin` path, we must
        // lock only the actor role and must not block on the target role row.
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM roles WHERE id = $1 FOR UPDATE")
            .bind(&grantee.id)
            .fetch_one(&mut *blocker)
            .await
            .unwrap();
        let bool_res = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            db::change_mapping_capability_with_trail(
                &pool,
                &grantee.id,
                &bc.name,
                "staff",
                true,
                &superadmin.id,
                false,
            ),
        )
        .await
        .expect("missing context !via_admin bool API must not wait on target role lock")
        .unwrap();
        assert!(!bool_res);

        let checked_err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            db::change_mapping_capability_checked_with_trail(
                &pool,
                &grantee.id,
                &bc.name,
                "staff",
                true,
                &superadmin.id,
                false,
            ),
        )
        .await
        .expect("missing context !via_admin checked API must not wait on target role lock")
        .unwrap_err();
        assert!(matches!(
            checked_err,
            skilj_core::Error::AccessControl(access_control::Error::GrantNotActive)
        ));
        blocker.rollback().await.unwrap();
    });
}

/// CONC-2: `list_private_field_grants_snapshot` locks `{schema}.private_field_grants`
/// and `{schema}.commands` in `ACCESS SHARE` mode before touching `public.roles`
/// or `public.role_access_mappings`, so a concurrent `hard_delete_bounded_context_with_trail`
/// (`DROP SCHEMA ... CASCADE`) cannot deadlock (`40P01`) with it (§251).
#[test]
fn private_field_grant_listing_does_not_deadlock_with_delete_context() {
    runtime().block_on(async {
        use sqlx::Connection as _;

        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let superadmin = seed_superadmin(&pool).await;
        let admin = seed_role(&pool).await;
        let grantor = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &unscoped_mapping(&admin, &bc, AccessLevel::Admin),
            Some(&superadmin.id),
        )
        .await
        .unwrap();
        db::grant_role_access_mapping_with_trail(
            &pool,
            &unscoped_mapping(&grantor, &bc, AccessLevel::Write),
            Some(&superadmin.id),
        )
        .await
        .unwrap();
        let grant_1 = blanket_grant(&grantor, &grantee, &bc);
        db::grant_private_field_access_with_trail(&pool, &grant_1)
            .await
            .unwrap();

        let lock_key: i64 = 0x3350_0001;
        let opts = (*pool.connect_options()).clone();
        let list_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .connect_with(opts.clone())
            .await
            .unwrap();
        let mut gate_conn = sqlx::PgConnection::connect_with(&opts).await.unwrap();

        sqlx::query(
            "CREATE FUNCTION pg_temp.pause_on_second_stmt(lock_key bigint) \
             RETURNS boolean LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF coalesce(current_setting('skilj_test.first_stmt', true), '') = '' THEN \
                 PERFORM set_config('skilj_test.first_stmt', statement_timestamp()::text, true); \
                 PERFORM pg_sleep(0.005); \
                 RETURN true; \
               END IF; \
               IF current_setting('skilj_test.first_stmt', true) <> statement_timestamp()::text THEN \
                 PERFORM pg_advisory_xact_lock_shared(lock_key); \
               END IF; \
               RETURN true; \
             END $$",
        )
        .execute(&list_pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TEMP VIEW pg_temp.roles AS \
             SELECT * FROM public.roles WHERE pg_temp.pause_on_second_stmt({lock_key})"
        )))
        .execute(&list_pool)
        .await
        .unwrap();

        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(lock_key)
            .execute(&mut gate_conn)
            .await
            .unwrap();

        let list_task = {
            let list_pool = list_pool.clone();
            let admin_id = admin.id.clone();
            let bc_name = bc.name.clone();
            let grantor_id = grantor.id.clone();
            tokio::spawn(async move {
                db::list_private_field_grants_snapshot(
                    &list_pool,
                    &admin_id,
                    &bc_name,
                    Some(&grantor_id),
                )
                .await
            })
        };

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            let waiting: Option<(i32,)> = sqlx::query_as(
                "SELECT pid FROM pg_locks \
                 WHERE locktype = 'advisory' \
                   AND objsubid = 1 \
                   AND ((classid::bigint << 32) | objid::bigint) = $1 \
                   AND NOT granted \
                 LIMIT 1",
            )
            .bind(lock_key)
            .fetch_optional(&pool)
            .await
            .unwrap();
            if waiting.is_some() {
                break;
            }
            if std::time::Instant::now() >= deadline {
                let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(lock_key)
                    .execute(&mut gate_conn)
                    .await;
                panic!("list_private_field_grants_snapshot did not pause at get_role_on");
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        let delete_task = {
            let pool = pool.clone();
            let bc_name = bc.name.clone();
            let superadmin_id = superadmin.id.clone();
            tokio::spawn(async move {
                db::hard_delete_bounded_context_with_trail(&pool, &bc_name, &superadmin_id).await
            })
        };

        let schema_name = format!("bc_{}", bc.name);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            let waiting: Option<(i32,)> = sqlx::query_as(
                "SELECT l.pid \
                 FROM pg_locks l \
                 JOIN pg_class c ON c.oid = l.relation \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 \
                   AND c.relname IN ('private_field_grants', 'commands') \
                   AND l.mode = 'AccessExclusiveLock' \
                   AND NOT l.granted \
                 LIMIT 1",
            )
            .bind(&schema_name)
            .fetch_optional(&pool)
            .await
            .unwrap();
            if waiting.is_some() {
                break;
            }
            if std::time::Instant::now() >= deadline {
                let waits: Vec<(i32, String)> = sqlx::query_as(
                    "SELECT l.pid, \
                            format('%s %s.%s %s', l.locktype, \
                                   coalesce(n.nspname, '-'), coalesce(c.relname, '-'), l.mode) \
                     FROM pg_locks l \
                     LEFT JOIN pg_class c ON c.oid = l.relation \
                     LEFT JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE NOT l.granted",
                )
                .fetch_all(&pool)
                .await
                .unwrap();
                let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(lock_key)
                    .execute(&mut gate_conn)
                    .await;
                panic!(
                    "hard_delete_bounded_context_with_trail did not block on {schema_name}.(private_field_grants|commands); waits={waits:?}"
                );
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(lock_key)
            .execute(&mut gate_conn)
            .await
            .unwrap();

        let (list_res, delete_res) = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            tokio::join!(list_task, delete_task)
        })
        .await
        .expect("listing and context deletion must finish without deadlock");

        let listed = list_res
            .unwrap()
            .expect("in-flight listing must succeed without 40P01")
            .unwrap();
        assert_eq!(
            listed.into_iter().map(|g| g.id).collect::<Vec<_>>(),
            vec![grant_1.id]
        );
        delete_res
            .unwrap()
            .expect("context deletion must succeed without 40P01");

        let post_err = db::list_private_field_grants_snapshot(
            &pool,
            &admin.id,
            &bc.name,
            Some(&grantor.id),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            post_err,
            skilj_core::Error::AccessControl(access_control::Error::GrantNotActive)
        ));

        list_pool.close().await;
        gate_conn.close().await.unwrap();

        // Reverse interleaving (`CODE-8` / `CONC-2` / `CLAUDE-1`): deletion
        // takes `SHARE ROW EXCLUSIVE` on `private_field_grants` (schema.rs:3135)
        // and `ACCESS EXCLUSIVE` on `commands` (the first table `DROP SCHEMA ...
        // CASCADE` locks in OID order) BEFORE `list_private_field_grants_snapshot`
        // starts. Because listing locks `commands` before `private_field_grants`,
        // it blocks on `commands` without holding `private_field_grants`, so
        // `DROP SCHEMA ... CASCADE` completes without `40P01` and listing fails
        // closed with `GrantNotActive` via the missing-schema savepoint.
        let bc2 = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &unscoped_mapping(&admin, &bc2, AccessLevel::Admin),
            Some(&superadmin.id),
        )
        .await
        .unwrap();
        db::grant_role_access_mapping_with_trail(
            &pool,
            &unscoped_mapping(&grantor, &bc2, AccessLevel::Write),
            Some(&superadmin.id),
        )
        .await
        .unwrap();
        let grant_2 = blanket_grant(&grantor, &grantee, &bc2);
        db::grant_private_field_access_with_trail(&pool, &grant_2)
            .await
            .unwrap();

        let schema2_name = format!("bc_{}", bc2.name);
        let schema2_ident = format!("\"{schema2_name}\"");
        let mut del_tx = pool.begin().await.unwrap();
        sqlx::query("SELECT name FROM bounded_contexts WHERE name = $1 FOR UPDATE")
            .bind(&bc2.name)
            .fetch_optional(&mut *del_tx)
            .await
            .unwrap();
        sqlx::query(
            "SELECT role_id FROM role_access_mappings \
             WHERE bounded_context = $1 AND status = 'active' ORDER BY role_id FOR UPDATE",
        )
        .bind(&bc2.name)
        .fetch_all(&mut *del_tx)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {schema2_ident}.private_field_grants IN SHARE ROW EXCLUSIVE MODE"
        )))
        .execute(&mut *del_tx)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {schema2_ident}.commands IN ACCESS EXCLUSIVE MODE"
        )))
        .execute(&mut *del_tx)
        .await
        .unwrap();

        let list2_task = {
            let pool = pool.clone();
            let admin_id = admin.id.clone();
            let bc2_name = bc2.name.clone();
            let grantor_id = grantor.id.clone();
            tokio::spawn(async move {
                db::list_private_field_grants_snapshot(
                    &pool,
                    &admin_id,
                    &bc2_name,
                    Some(&grantor_id),
                )
                .await
            })
        };

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            let waiting: Option<(i32,)> = sqlx::query_as(
                "SELECT l.pid \
                 FROM pg_locks l \
                 JOIN pg_class c ON c.oid = l.relation \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 \
                   AND c.relname = 'commands' \
                   AND l.mode = 'AccessShareLock' \
                   AND NOT l.granted \
                 LIMIT 1",
            )
            .bind(&schema2_name)
            .fetch_optional(&pool)
            .await
            .unwrap();
            if waiting.is_some() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "list_private_field_grants_snapshot did not block on {schema2_name}.commands"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        // Now finish `DROP SCHEMA ... CASCADE` on `del_tx`: if listing had
        // locked `private_field_grants` before `commands`, this would deadlock
        // with `40P01`.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {schema2_ident} CASCADE"
        )))
        .execute(&mut *del_tx)
        .await
        .expect("DROP SCHEMA CASCADE must not deadlock with listing waiting on commands");
        sqlx::query("DELETE FROM bounded_contexts WHERE name = $1")
            .bind(&bc2.name)
            .execute(&mut *del_tx)
            .await
            .unwrap();
        skilj_core::db::commit(del_tx).await.unwrap();

        let list2_err = tokio::time::timeout(std::time::Duration::from_secs(15), list2_task)
            .await
            .expect("reverse-interleaving listing must finish after deletion commits")
            .unwrap()
            .unwrap_err();
        assert!(matches!(
            list2_err,
            skilj_core::Error::AccessControl(access_control::Error::GrantNotActive)
        ));
    });
}

/// Regression for CODE-14: `grant_private_field_access_with_trail` rejects
/// non-active or pre-revoked `PrivateFieldGrant` inputs instead of silently
/// resetting them to `Active` and persisting them.
#[test]
fn revoked_private_field_grant_input_is_rejected_without_persisting() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.read().await;
        let grantor = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;
        db::grant_role_access_mapping_with_trail(
            &pool,
            &unscoped_mapping(&grantor, &bc, AccessLevel::Write),
            None,
        )
        .await
        .unwrap();

        let revoked_status_only = PrivateFieldGrant {
            status: TokenStatus::Revoked,
            revoked_at: None,
            ..blanket_grant(&grantor, &grantee, &bc)
        };
        let active_with_revoked_at = PrivateFieldGrant {
            status: TokenStatus::Active,
            revoked_at: Some(now()),
            ..blanket_grant(&grantor, &grantee, &bc)
        };
        let revoked_status_and_timestamp = PrivateFieldGrant {
            status: TokenStatus::Revoked,
            revoked_at: Some(now()),
            ..blanket_grant(&grantor, &grantee, &bc)
        };

        for bad in [
            revoked_status_only,
            active_with_revoked_at,
            revoked_status_and_timestamp,
        ] {
            let err = db::grant_private_field_access_with_trail(&pool, &bad)
                .await
                .expect_err("non-active private-field grant input must be rejected");
            assert!(
                matches!(
                    err,
                    skilj_core::Error::AccessControl(
                        access_control::Error::PrivateFieldGrantNotActive
                    )
                ),
                "expected PrivateFieldGrantNotActive, got {err:?}"
            );
            assert!(db::get_private_field_grant(&pool, &bc.name, &bad.id)
                .await
                .unwrap()
                .is_none());
            assert!(private_field_events(&pool, &bad.id).await.is_empty());
        }
    });
}

/// Regression for CODE-13, CONC-6, and CODE-15: `grant_private_field_access_with_trail`
/// holds `FOR SHARE OF m` on the grantor's active mapping and locks `{schema}.event_types`
/// / `{schema}.command_types` `FOR SHARE` before reloading and validating a named record,
/// so concurrent type re-registrations tightening `owner_tag_key` serialize with the
/// grant transaction in both directions and cannot leave an out-of-scope grant committed.
#[test]
fn private_field_grant_locks_record_type_against_concurrent_owner_tightening() {
    use skilj_core::event_store::{Command, CommandType, Event, EventType};
    use skilj_core::shared::{Metadata, PrivateField, PrivateFieldKind, Tag, TagMapping};

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let superadmin = seed_superadmin(&pool).await;
        let grantor = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;

        db::grant_role_access_mapping_with_trail(
            &pool,
            &scoped_mapping(&grantor, &bc, AccessLevel::Write, Some("acme")),
            Some(&superadmin.id),
        )
        .await
        .unwrap();

        let schema = r#"{"type":"object","properties":{"company_id":{"type":"string"},"note":{"type":"string"}}}"#;
        let tag_mappings = vec![TagMapping {
            key: "company".into(),
            field: "company_id".into(),
            blind: false,
        }];
        let private_fields = vec![PrivateField {
            field: "note".into(),
            kind: PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }];
        let make_et = |name: &str, owner_tag_key: Option<&str>| EventType {
            bounded_context: bc.clone(),
            name: name.into(),
            schema: schema.into(),
            schema_version: 1,
            tag_mappings: tag_mappings.clone(),
            owner_tag_key: owner_tag_key.map(str::to_string),
            sensitive_fields: Vec::new(),
            private_fields: private_fields.clone(),
            blob_fields: Vec::new(),
            external_creation_allowed: false,
            direct_creation_allowed: true,
            system_triggered_allowed: false,
            system_triggered_schedule: None,
            missed_occurrence_policy: None,
            schedule_position: None,
            last_fired_at: None,
            event_read_allowed: true,
        };
        let ownerless_et = make_et("CaseNoteAdded", None);
        let ownerless_ct = CommandType {
            bounded_context: bc.clone(),
            name: "AddCaseNote".into(),
            schema: schema.into(),
            schema_version: 1,
            tag_mappings: tag_mappings.clone(),
            owner_tag_key: None,
            sensitive_fields: Vec::new(),
            private_fields: private_fields.clone(),
            blob_fields: Vec::new(),
            rest_trigger_allowed: false,
        };
        let reverse_et = make_et("UnownedNote", None);
        db::upsert_event_type(&pool, &ownerless_et).await.unwrap();
        db::upsert_command_type(&pool, &ownerless_ct).await.unwrap();
        db::upsert_event_type(&pool, &reverse_et).await.unwrap();

        let payload = r#"{"company_id":"globex","note":"secret"}"#.to_string();
        let tags = vec![Tag {
            key: "company".into(),
            value: Some("globex".into()),
        }];
        let cmd = Command {
            id: generate_token_id(),
            bounded_context: bc.clone(),
            command_type: ownerless_ct.clone(),
            payload: payload.clone(),
            metadata: Metadata {
                r#type: "AddCaseNote".into(),
                version: 1,
                client_id: grantor.id.clone(),
                created_at: now(),
                correlation_id: None,
                causation_id: None,
            },
            encryption_keys: Vec::new(),
            consistency_tags: tags.clone(),
            consistency_query: Vec::new(),
            consistency_boundary: None,
        };
        let mut seed_tx = pool.begin().await.unwrap();
        let seq1 = db::next_sequence(&mut *seed_tx, &bc.name).await.unwrap();
        let cmd_row_id = db::insert_command(&mut seed_tx, &cmd, &[]).await.unwrap();
        let ev1 = Event {
            bounded_context: bc.clone(),
            event_type: ownerless_et.clone(),
            payload: payload.clone(),
            metadata: Metadata {
                r#type: "CaseNoteAdded".into(),
                version: 1,
                client_id: grantor.id.clone(),
                created_at: now(),
                correlation_id: None,
                causation_id: None,
            },
            sequence: seq1,
            tags: tags.clone(),
            encryption_keys: Vec::new(),
            origin: EventOrigin::CommandTriggered {
                command: Box::new(cmd.clone()),
            },
        };
        db::insert_event(&mut *seed_tx, &ev1, Some(cmd_row_id))
            .await
            .unwrap();
        let seq2 = db::next_sequence(&mut *seed_tx, &bc.name).await.unwrap();
        let ev2 = Event {
            bounded_context: bc.clone(),
            event_type: reverse_et.clone(),
            payload,
            metadata: Metadata {
                r#type: "UnownedNote".into(),
                version: 1,
                client_id: grantor.id.clone(),
                created_at: now(),
                correlation_id: None,
                causation_id: None,
            },
            sequence: seq2,
            tags,
            encryption_keys: Vec::new(),
            origin: EventOrigin::DirectlyCreated,
        };
        db::insert_event(&mut *seed_tx, &ev2, None).await.unwrap();
        db::commit(seed_tx).await.unwrap();

        let schema_ident = format!("\"bc_{}\"", bc.name);
        // Reserve a dedicated observer connection before taking any locks
        // (including `admin.sequence`) so polling cannot starve behind
        // parallel trail writers competing for the shared pool (CONC-13).
        let (observer_pool, _) = single_connection_pool(&pool).await;

        // 1. Event-type tightening race + CODE-15 / CONC-12 grantor `FOR SHARE OF m` check.
        let (blocker_pool, blocker_pid) = single_connection_pool(&pool).await;
        let (writer_pool, writer_pid) = single_connection_pool(&pool).await;
        let (upd_pool, upd_pid) = single_connection_pool(&pool).await;
        let mut blocker_tx = blocker_pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT name FROM {schema_ident}.event_types WHERE name = 'CaseNoteAdded' FOR UPDATE"
        )))
        .fetch_one(&mut *blocker_tx)
        .await
        .unwrap();

        let ev_grant = PrivateFieldGrant {
            event_sequence: Some(ev1.sequence),
            field: Some("note".into()),
            ..blanket_grant(&grantor, &grantee, &bc)
        };
        let ev_grant_id = ev_grant.id.clone();
        let writer = tokio::spawn(async move {
            let res = db::grant_private_field_access_with_trail(&writer_pool, &ev_grant).await;
            writer_pool.close().await;
            res
        });

        wait_until_pid_blocked_by(
            &observer_pool,
            blocker_pid,
            writer_pid,
            "grant_private_field_access_with_trail waiting on event_types FOR SHARE",
        )
        .await;

        // CODE-15 / CONC-12: while paused on event_types, writer must hold `FOR SHARE OF m`
        // on grantor's active mapping so `writer_pid` specifically blocks `upd_pid`.
        let (u_grantor, u_bc, u_root) = (grantor.id.clone(), bc.name.clone(), superadmin.id.clone());
        let upd_task = tokio::spawn(async move {
            let probe = BTreeSet::from(["probe".to_string()]);
            let res = db::set_mapping_delegable_with_trail(
                &upd_pool, &u_grantor, &u_bc, &probe, &u_root,
            )
            .await;
            upd_pool.close().await;
            res
        });
        wait_until_pid_blocked_by(
            &observer_pool,
            writer_pid,
            upd_pid,
            "mapping update waiting on grantor's FOR SHARE OF m lock",
        )
        .await;

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema_ident}.event_types SET owner_tag_key = 'company' WHERE name = 'CaseNoteAdded'"
        )))
        .execute(&mut *blocker_tx)
        .await
        .unwrap();
        db::commit(blocker_tx).await.unwrap();
        blocker_pool.close().await;

        let err = writer
            .await
            .unwrap()
            .expect_err("private-field writer must reject event whose type gained owner_tag_key");
        assert_eq!(err.code(), access_control::Error::GrantScopeMismatch.code());
        assert!(db::get_private_field_grant(&pool, &bc.name, &ev_grant_id)
            .await
            .unwrap()
            .is_none());
        assert!(private_field_events(&pool, &ev_grant_id).await.is_empty());
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(10), upd_task)
                .await
                .expect("mapping update must finish after private-field writer rolls back")
                .unwrap()
                .unwrap()
        );

        // 2. Command-type tightening race.
        let (cmd_blocker_pool, cmd_blocker_pid) = single_connection_pool(&pool).await;
        let (cmd_writer_pool, cmd_writer_pid) = single_connection_pool(&pool).await;
        let mut cmd_blocker_tx = cmd_blocker_pool.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT name FROM {schema_ident}.command_types WHERE name = 'AddCaseNote' FOR UPDATE"
        )))
        .fetch_one(&mut *cmd_blocker_tx)
        .await
        .unwrap();

        let cmd_grant = PrivateFieldGrant {
            command_id: Some(cmd.id.clone()),
            field: Some("note".into()),
            ..blanket_grant(&grantor, &grantee, &bc)
        };
        let cmd_grant_id = cmd_grant.id.clone();
        let cmd_writer = tokio::spawn(async move {
            let res = db::grant_private_field_access_with_trail(&cmd_writer_pool, &cmd_grant).await;
            cmd_writer_pool.close().await;
            res
        });

        wait_until_pid_blocked_by(
            &observer_pool,
            cmd_blocker_pid,
            cmd_writer_pid,
            "grant_private_field_access_with_trail waiting on command_types FOR SHARE",
        )
        .await;

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema_ident}.command_types SET owner_tag_key = 'company' WHERE name = 'AddCaseNote'"
        )))
        .execute(&mut *cmd_blocker_tx)
        .await
        .unwrap();
        db::commit(cmd_blocker_tx).await.unwrap();
        cmd_blocker_pool.close().await;

        let cmd_err = cmd_writer
            .await
            .unwrap()
            .expect_err("private-field writer must reject command whose type gained owner_tag_key");
        assert_eq!(
            cmd_err.code(),
            access_control::Error::GrantScopeMismatch.code()
        );
        assert!(db::get_private_field_grant(&pool, &bc.name, &cmd_grant_id)
            .await
            .unwrap()
            .is_none());
        assert!(private_field_events(&pool, &cmd_grant_id).await.is_empty());

        // 3. Reverse order: while grant holds `FOR SHARE` on `event_types` and waits
        // on admin's sequence lock, concurrent `upsert_event_type` tightening
        // `owner_tag_key` blocks until the grant transaction commits.
        let (seq_pool, seq_pid) = single_connection_pool(&pool).await;
        let (rev_writer_pool, rev_writer_pid) = single_connection_pool(&pool).await;
        let (upsert_pool, upsert_pid) = single_connection_pool(&pool).await;
        let mut seq_tx = seq_pool.begin().await.unwrap();
        let _ = db::next_sequence(&mut *seq_tx, ADMIN_BOUNDED_CONTEXT_NAME)
            .await
            .unwrap();

        let rev_grant = PrivateFieldGrant {
            event_sequence: Some(ev2.sequence),
            field: Some("note".into()),
            ..blanket_grant(&grantor, &grantee, &bc)
        };
        let rev_grant_id = rev_grant.id.clone();
        let rev_writer = tokio::spawn(async move {
            let res = db::grant_private_field_access_with_trail(&rev_writer_pool, &rev_grant).await;
            rev_writer_pool.close().await;
            res
        });

        wait_until_pid_transitively_blocked_by(
            &observer_pool,
            seq_pid,
            rev_writer_pid,
            "private-field writer waiting on admin sequence lock",
        )
        .await;

        let tightened_reverse_et = make_et("UnownedNote", Some("company"));
        let upsert_task = tokio::spawn(async move {
            let res = db::upsert_event_type(&upsert_pool, &tightened_reverse_et).await;
            upsert_pool.close().await;
            res
        });

        wait_until_pid_blocked_by(
            &observer_pool,
            rev_writer_pid,
            upsert_pid,
            "upsert_event_type waiting on event_types FOR SHARE",
        )
        .await;

        // Roll back `seq_tx` so no gap is left in the admin sequence.
        seq_tx.rollback().await.unwrap();
        seq_pool.close().await;
        observer_pool.close().await;

        tokio::time::timeout(std::time::Duration::from_secs(15), rev_writer)
            .await
            .expect("private-field writer must commit once sequence lock releases")
            .unwrap()
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(15), upsert_task)
            .await
            .expect("upsert_event_type must complete after private-field writer commits")
            .unwrap()
            .unwrap();
        assert!(db::get_private_field_grant(&pool, &bc.name, &rev_grant_id)
            .await
            .unwrap()
            .is_some());
    });
}

/// Regression for CODE-17: revoking an unrelated bounded-context creator role
/// between hydrating the acting admin mapping and locking the target mapping
/// under `READ COMMITTED` must not cause a false `GrantBoundedContextMismatch`
/// (`check_capability_actor` compares contexts with `BoundedContext::same_as`, §179).
#[test]
fn capability_grant_succeeds_when_unrelated_context_creator_revoked_mid_flight() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.write().await;
        let superadmin = seed_superadmin(&pool).await;
        let creator = seed_superadmin(&pool).await;
        let mut roles = vec![seed_role(&pool).await, seed_role(&pool).await];
        roles.sort_by(|a, b| a.id.cmp(&b.id));
        let target = roles.pop().unwrap();
        let admin = roles.pop().unwrap();
        assert!(admin.id < target.id);

        let bc = BoundedContext {
            name: format!("bc_{}", generate_token_id()),
            status: BoundedContextStatus::Active,
            created_at: now(),
            created_by: ContextCreator::SuperadminCreator {
                role: creator.clone(),
            },
            template: None,
        };
        db::insert_bounded_context(&pool, &bc).await.unwrap();

        let mut admin_mapping = scoped_mapping(&admin, &bc, AccessLevel::Admin, Some("tenant-a"));
        admin_mapping.delegable = BTreeSet::from(["staff".to_string()]);
        db::grant_role_access_mapping_with_trail(&pool, &admin_mapping, Some(&superadmin.id))
            .await
            .unwrap();
        db::grant_role_access_mapping_with_trail(
            &pool,
            &scoped_mapping(&target, &bc, AccessLevel::Write, Some("tenant-a")),
            Some(&superadmin.id),
        )
        .await
        .unwrap();

        let (observer_pool, _) = single_connection_pool(&pool).await;
        let (blocker_pool, blocker_pid) = single_connection_pool(&pool).await;
        let (writer_pool, writer_pid) = single_connection_pool(&pool).await;

        let mut blocker_tx = blocker_pool.begin().await.unwrap();
        // Block the acting `admin` mapping row (first in ascending `role_id`
        // order): `writer` starts `admin`'s `SELECT ... FOR SHARE OF m` (taking
        // a `READ COMMITTED` snapshot with `creator.status == Active`) and
        // pauses before `target`'s `SELECT` begins. Revoking `creator` while
        // paused and rolling back `blocker_tx` without modifying `admin`'s row
        // guarantees `admin_mapping` hydrates `creator.status == Active` while
        // `target_mapping`'s subsequent `SELECT` hydrates `creator.status ==
        // Revoked` (CODE-17 / CODE-20 / CONC-14).
        sqlx::query(
            "SELECT role_id FROM role_access_mappings \
             WHERE role_id = $1 AND bounded_context = $2 AND status = 'active' FOR UPDATE",
        )
        .bind(&admin.id)
        .bind(&bc.name)
        .fetch_one(&mut *blocker_tx)
        .await
        .unwrap();

        let (t_id, bc_name, a_id) = (target.id.clone(), bc.name.clone(), admin.id.clone());
        let writer = tokio::spawn(async move {
            let res = db::change_mapping_capability_checked_with_trail(
                &writer_pool,
                &t_id,
                &bc_name,
                "staff",
                true,
                &a_id,
                true,
            )
            .await;
            writer_pool.close().await;
            res
        });

        wait_until_pid_blocked_by(
            &observer_pool,
            blocker_pid,
            writer_pid,
            "writer waiting on admin mapping lock while creator is active",
        )
        .await;

        // Revoke the unrelated context creator role while `admin`'s SELECT is
        // paused on its pre-revoke snapshot, before `target`'s SELECT starts.
        let revoked_creator = Role {
            status: RoleStatus::Revoked,
            revoked_at: Some(now()),
            ..creator
        };
        db::revoke_role_and_mappings(&pool, &revoked_creator, &superadmin.id)
            .await
            .unwrap();

        blocker_tx.rollback().await.unwrap();
        blocker_pool.close().await;
        observer_pool.close().await;

        let updated = writer
            .await
            .unwrap()
            .expect("revoking unrelated context creator mid-flight must not trigger GrantBoundedContextMismatch");
        assert!(updated.capabilities.contains("staff"));
        assert!(kinds(&trail(&pool, &target, &bc).await)
            .contains(&AccessEventKind::CapabilityGranted));
        assert!(matches!(
            db::get_bounded_context(&pool, &bc.name)
                .await
                .unwrap()
                .unwrap()
                .created_by,
            ContextCreator::SuperadminCreator { role } if role.status == RoleStatus::Revoked
        ));
    });
}

/// Regression for CONC-16: `grant_private_field_access_with_trail` conditionally
/// projects `payload` when an `Addressed` private field is checked (accepting
/// the addressed party and rejecting non-addressees), while `Own`-only shares
/// succeed on large records without transferring the record payload.
#[test]
fn addressed_private_field_grant_loads_payload_while_own_grant_elides_it() {
    use skilj_core::event_store::{Command, CommandType, Event, EventType};
    use skilj_core::shared::{Metadata, PrivateField, PrivateFieldKind, Tag, TagMapping};

    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let _serial = ROLE_LOCK_OR_SCHEMA_DROP.read().await;
        let creator = seed_role(&pool).await;
        let recipient = seed_role(&pool).await;
        let bystander = seed_role(&pool).await;
        let grantee = seed_role(&pool).await;
        let bc = seed_bounded_context(&pool).await;

        for role in [&creator, &recipient, &bystander] {
            db::grant_role_access_mapping_with_trail(
                &pool,
                &scoped_mapping(role, &bc, AccessLevel::Write, Some("acme")),
                None,
            )
            .await
            .unwrap();
        }

        let schema = r#"{"type":"object","properties":{"company_id":{"type":"string"},"recipient":{"type":"string"},"own_note":{"type":"string"},"recipient_note":{"type":"string"}}}"#;
        let tag_mappings = vec![TagMapping {
            key: "company".into(),
            field: "company_id".into(),
            blind: false,
        }];
        let private_fields = vec![
            PrivateField {
                field: "own_note".into(),
                kind: PrivateFieldKind::Own,
                capability: None,
                addressee_field: None,
            },
            PrivateField {
                field: "recipient_note".into(),
                kind: PrivateFieldKind::Addressed,
                capability: None,
                addressee_field: Some("recipient".into()),
            },
        ];
        let et = EventType {
            bounded_context: bc.clone(),
            name: "MixedPrivateNote".into(),
            schema: schema.into(),
            schema_version: 1,
            tag_mappings: tag_mappings.clone(),
            owner_tag_key: Some("company".into()),
            sensitive_fields: Vec::new(),
            private_fields: private_fields.clone(),
            blob_fields: Vec::new(),
            external_creation_allowed: false,
            direct_creation_allowed: true,
            system_triggered_allowed: false,
            system_triggered_schedule: None,
            missed_occurrence_policy: None,
            schedule_position: None,
            last_fired_at: None,
            event_read_allowed: true,
        };
        let ct = CommandType {
            bounded_context: bc.clone(),
            name: "RecordMixedPrivateNote".into(),
            schema: schema.into(),
            schema_version: 1,
            tag_mappings,
            owner_tag_key: Some("company".into()),
            sensitive_fields: Vec::new(),
            private_fields,
            blob_fields: Vec::new(),
            rest_trigger_allowed: false,
        };
        db::upsert_event_type(&pool, &et).await.unwrap();
        db::upsert_command_type(&pool, &ct).await.unwrap();

        let payload = format!(
            r#"{{"company_id":"acme","recipient":"{}","own_note":"mine","recipient_note":"yours","pad":"{}"}}"#,
            recipient.external_subject,
            "x".repeat(64 * 1024)
        );
        let tags = vec![Tag {
            key: "company".into(),
            value: Some("acme".into()),
        }];
        let cmd = Command {
            id: generate_token_id(),
            bounded_context: bc.clone(),
            command_type: ct,
            payload: payload.clone(),
            metadata: Metadata {
                r#type: "RecordMixedPrivateNote".into(),
                version: 1,
                client_id: creator.id.clone(),
                created_at: now(),
                correlation_id: None,
                causation_id: None,
            },
            encryption_keys: Vec::new(),
            consistency_tags: tags.clone(),
            consistency_query: Vec::new(),
            consistency_boundary: None,
        };
        let mut tx = pool.begin().await.unwrap();
        let seq = db::next_sequence(&mut *tx, &bc.name).await.unwrap();
        let cmd_row_id = db::insert_command(&mut tx, &cmd, &[]).await.unwrap();
        let ev = Event {
            bounded_context: bc.clone(),
            event_type: et,
            payload,
            metadata: Metadata {
                r#type: "MixedPrivateNote".into(),
                version: 1,
                client_id: creator.id.clone(),
                created_at: now(),
                correlation_id: None,
                causation_id: None,
            },
            sequence: seq,
            tags,
            encryption_keys: Vec::new(),
            origin: EventOrigin::CommandTriggered {
                command: Box::new(cmd.clone()),
            },
        };
        db::insert_event(&mut *tx, &ev, Some(cmd_row_id))
            .await
            .unwrap();
        db::commit(tx).await.unwrap();

        // Addressed recipient can share `recipient_note` (and record-level `None`) on
        // both the event and command; bystander is rejected with NotDefaultPrivateReader.
        for g in [
            PrivateFieldGrant {
                event_sequence: Some(ev.sequence),
                field: Some("recipient_note".into()),
                ..blanket_grant(&recipient, &grantee, &bc)
            },
            PrivateFieldGrant {
                event_sequence: Some(ev.sequence),
                field: None,
                ..blanket_grant(&recipient, &grantee, &bc)
            },
            PrivateFieldGrant {
                command_id: Some(cmd.id.clone()),
                field: Some("recipient_note".into()),
                ..blanket_grant(&recipient, &grantee, &bc)
            },
            PrivateFieldGrant {
                event_sequence: Some(ev.sequence),
                field: Some("own_note".into()),
                ..blanket_grant(&creator, &grantee, &bc)
            },
            PrivateFieldGrant {
                command_id: Some(cmd.id.clone()),
                field: Some("own_note".into()),
                ..blanket_grant(&creator, &grantee, &bc)
            },
        ] {
            db::grant_private_field_access_with_trail(&pool, &g)
                .await
                .unwrap();
        }

        for denied in [
            PrivateFieldGrant {
                event_sequence: Some(ev.sequence),
                field: Some("recipient_note".into()),
                ..blanket_grant(&bystander, &grantee, &bc)
            },
            PrivateFieldGrant {
                command_id: Some(cmd.id.clone()),
                field: Some("recipient_note".into()),
                ..blanket_grant(&bystander, &grantee, &bc)
            },
        ] {
            let err = db::grant_private_field_access_with_trail(&pool, &denied)
                .await
                .unwrap_err();
            assert_eq!(
                err.code(),
                access_control::Error::NotDefaultPrivateReader.code()
            );
        }
    });
}
