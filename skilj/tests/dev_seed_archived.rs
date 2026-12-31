//! `seed_admin` after a bounded context is archived: the dev server's
//! restart-after-archive flow (docs/architecture.md §220).
//!
//! Before the fix, `seed_admin` silently re-granted Admin access onto the
//! archived context (a raw `db::insert_role_access_mapping` with no status
//! check), and the next `build()` failed hard with
//! `bounded_context_archived` - a startup failure with no in-product
//! recovery. After the fix, `seed_admin` skips the archived context (no
//! grant created, no mapping in the returned `DevAdmin`), and `build()`
//! reports its types as `skipped_no_access` and succeeds - the same
//! designed behavior as any context the reconciliation role has no grant
//! on, matching `access_control::grant_role_access_mapping`'s refusal to
//! grant onto a non-active context.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use skilj::{CommandType, EventType, Skilj};
use skilj_core::db;
use skilj_core::event_store::{BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{generate_token_id, CommandDecision, EventSpec};

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().unwrap())
}

fn is_row_not_found(error: &skilj_core::Error) -> bool {
    matches!(error, skilj_core::Error::Database(sqlx::Error::RowNotFound))
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct DepositedPayload {
    amount: i64,
}

struct Deposited;

impl EventType for Deposited {
    type Payload = DepositedPayload;
    const NAME: &'static str = "Deposited";
}

enum WalletEvent {
    #[allow(
        dead_code,
        reason = "the event enum's shape needs this variant; this test never reads its payload"
    )]
    Deposited(DepositedPayload),
}

impl BoundedContextEvent for WalletEvent {
    fn try_from_event(event: &Event) -> Option<Result<Self, serde_json::Error>> {
        match event.event_type.name.as_str() {
            "Deposited" => Some(serde_json::from_str(&event.payload).map(WalletEvent::Deposited)),
            _ => None,
        }
    }
}

struct Deposit;

impl CommandType for Deposit {
    type Payload = DepositedPayload;
    type Event = WalletEvent;
    const NAME: &'static str = "Deposit";
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "Deposited".to_string(),
                payload: serde_json::json!({ "amount": payload.amount }),
            }],
        }
    }
}

/// The dev restart-after-archive flow: seed + build succeeds; the context
/// is archived; seed again skips the archived context (no grant created);
/// build succeeds with the archived context's types in
/// `skipped_no_access` instead of failing with `bounded_context_archived`.
#[test]
fn seed_admin_skips_an_archived_bounded_context_on_restart() {
    runtime().block_on(async {
        let Some(database_url) =
            skilj_test_support::database_url("skilj_dev_seed_archived_test").await
        else {
            return;
        };
        let bc_name = format!("wallet_{}", generate_token_id());

        // 1. Seed + build: the baseline, everything active and registered.
        let first = skilj::dev::seed_admin(&database_url, "first", &[&bc_name])
            .await
            .unwrap();
        let (skilj, report) = Skilj::builder(database_url.clone())
            .pool_options(skilj::PgPoolOptions::new().max_connections(4))
            .bounded_context(bc_name.clone())
            .event_type::<Deposited>()
            .command_type::<Deposit>()
            .reconciliation_role(first.external_subject())
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
        first.close().await;

        // 2. Archive the bounded context - the same state the admin
        // console's `archiveBoundedContext` leaves it in.
        let pool = db::connect(&database_url).await.unwrap();
        db::update_bounded_context_status(&pool, &bc_name, BoundedContextStatus::Archived)
            .await
            .unwrap();
        pool.close().await;

        // 3. Seed again - what a restarted dev server does. Before the fix
        // this silently created a fresh Admin grant onto the archived
        // context; after the fix it skips it (no grant, no mapping).
        let admin = skilj::dev::seed_admin(&database_url, "second", &[&bc_name])
            .await
            .unwrap();

        // 4. The archived context has no mapping: create_command_token for
        // it fails with row_not_found, the same as for any context
        // seed_admin wasn't given (or that it skipped).
        let token = admin.create_command_token(&bc_name, "Deposit").await;
        assert!(
            is_row_not_found(&token.unwrap_err()),
            "seed_admin should not have a mapping for an archived context"
        );

        // 5. build() succeeds - the designed behavior for a context the
        // reconciliation role has no grant on: its types are reported as
        // skipped_no_access, not failed as bounded_context_archived.
        let (skilj, report) = Skilj::builder(database_url)
            .pool_options(skilj::PgPoolOptions::new().max_connections(4))
            .bounded_context(bc_name.clone())
            .event_type::<Deposited>()
            .command_type::<Deposit>()
            .reconciliation_role(admin.external_subject())
            .build()
            .await
            .unwrap();
        assert!(
            report
                .skipped_no_access
                .contains(&format!("{bc_name}/Deposited")),
            "archived context's event type should be skipped: {:?}",
            report.skipped_no_access
        );
        assert!(
            report
                .skipped_no_access
                .contains(&format!("{bc_name}/Deposit")),
            "archived context's command type should be skipped: {:?}",
            report.skipped_no_access
        );

        admin.close().await;
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}

/// A mixed list: the active context gets a grant and its types register;
/// the archived context is skipped and its types land in
/// `skipped_no_access`. Both in one `seed_admin` call, both in one
/// `build()`.
#[test]
fn seed_admin_grants_active_and_skips_archived_in_one_call() {
    runtime().block_on(async {
        let Some(database_url) =
            skilj_test_support::database_url("skilj_dev_seed_mixed_archived_test").await
        else {
            return;
        };
        let active_bc = format!("wallet_{}", generate_token_id());
        let archived_bc = format!("wallet_{}", generate_token_id());

        // Create and archive the second context before seed_admin ever
        // sees it: insert it active, then flip to archived.
        let pool = db::connect(&database_url).await.unwrap();
        db::migrate(&pool).await.unwrap();
        db::insert_bounded_context(
            &pool,
            &skilj_core::event_store::BoundedContext {
                name: archived_bc.clone(),
                status: BoundedContextStatus::Active,
                created_at: jiff::Timestamp::now(),
                created_by: skilj_core::bootstrap::ContextCreator::SystemCreator,
                template: None,
            },
        )
        .await
        .unwrap();
        db::update_bounded_context_status(&pool, &archived_bc, BoundedContextStatus::Archived)
            .await
            .unwrap();
        pool.close().await;

        // seed_admin with both: the active one gets a grant, the archived
        // one is skipped.
        let admin = skilj::dev::seed_admin(&database_url, "mixed", &[&active_bc, &archived_bc])
            .await
            .unwrap();

        // The active context has a mapping; the archived one does not.
        let active_token = admin.create_command_token(&active_bc, "Deposit").await;
        assert!(
            is_row_not_found(&active_token.unwrap_err()),
            "the command type isn't registered yet, but the mapping exists"
        );
        let archived_token = admin.create_command_token(&archived_bc, "Deposit").await;
        assert!(
            is_row_not_found(&archived_token.unwrap_err()),
            "seed_admin should not have a mapping for an archived context"
        );

        // build() succeeds: the active context's types register, the
        // archived context's types are skipped_no_access.
        let (skilj, report) = Skilj::builder(database_url)
            .pool_options(skilj::PgPoolOptions::new().max_connections(4))
            .bounded_context(active_bc.clone())
            .bounded_context(archived_bc.clone())
            .event_type::<Deposited>()
            .command_type::<Deposit>()
            .reconciliation_role(admin.external_subject())
            .build()
            .await
            .unwrap();
        assert!(
            !report
                .skipped_no_access
                .contains(&format!("{active_bc}/Deposited")),
            "active context should not be skipped: {:?}",
            report.skipped_no_access
        );
        assert!(
            report
                .skipped_no_access
                .contains(&format!("{archived_bc}/Deposited")),
            "archived context should be skipped: {:?}",
            report.skipped_no_access
        );

        admin.close().await;
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}
