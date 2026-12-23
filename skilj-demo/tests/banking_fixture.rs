//! `skilj-test-fixture`'s real-world adopter proof (issue #19,
//! docs/architecture.md §45): the same `banking.rs` scenarios the real
//! Postgres-backed integration suite (`tests/banking.rs`) exercises end
//! to end, here run purely in-process against `decide()`/`project()`
//! directly - no `Skilj::builder().build()`, no embedded Postgres, no
//! HTTP round trip. Not a replacement for `tests/banking.rs` (which
//! still owns proving persistence/DCB conflict handling/access control
//! actually work) - a much faster complement for the plugin author's own
//! decision/fold logic.

use skilj_core::shared::EventSpec;
use skilj_demo::banking::{
    AccountBalance, AccountBalanceSnapshot, AccountBalanceSnapshotState, AccountBalanceState,
    BankingEvent, DepositMoney, DepositMoneyPayload, MoneyDepositedPayload, MoneyWithdrawnPayload,
    WithdrawMoney, WithdrawMoneyPayload,
};
use skilj_test_fixture::command::GivenEvents as GivenCommandEvents;
use skilj_test_fixture::projection::GivenEvents as GivenProjectionEvents;

#[test]
fn deposit_of_a_positive_amount_is_accepted() {
    GivenCommandEvents::<DepositMoney>::new()
        .when(DepositMoneyPayload {
            account_id: "a".into(),
            amount: 100,
        })
        .then_accepted(vec![EventSpec {
            event_type: "MoneyDeposited".into(),
            payload: serde_json::json!({ "account_id": "a", "amount": 100 }),
        }]);
}

#[test]
fn deposit_of_a_non_positive_amount_is_rejected() {
    GivenCommandEvents::<DepositMoney>::new()
        .when(DepositMoneyPayload {
            account_id: "a".into(),
            amount: 0,
        })
        .then_rejected("invalid_amount");
}

#[test]
fn withdrawal_within_balance_is_accepted() {
    GivenCommandEvents::<WithdrawMoney>::new()
        .event(BankingEvent::MoneyDeposited(MoneyDepositedPayload {
            account_id: "a".into(),
            amount: 100,
        }))
        .when(WithdrawMoneyPayload {
            account_id: "a".into(),
            amount: 60,
        })
        .then_accepted(vec![EventSpec {
            event_type: "MoneyWithdrawn".into(),
            payload: serde_json::json!({ "account_id": "a", "amount": 60 }),
        }]);
}

#[test]
fn withdrawal_beyond_balance_is_rejected() {
    // Only account "a"'s own history is given - the exact `matching_events`
    // scoping `decide_withdraw_money`'s own doc comment describes; this
    // fixture doesn't reconstruct that scoping itself (see the crate root
    // doc comment), it's just given directly, by construction.
    GivenCommandEvents::<WithdrawMoney>::new()
        .event(BankingEvent::MoneyDeposited(MoneyDepositedPayload {
            account_id: "a".into(),
            amount: 100,
        }))
        .event(BankingEvent::MoneyWithdrawn(MoneyWithdrawnPayload {
            account_id: "a".into(),
            amount: 100,
        }))
        .when(WithdrawMoneyPayload {
            account_id: "a".into(),
            amount: 1,
        })
        .then_rejected("insufficient_funds");
}

#[test]
fn account_balance_projection_folds_deposits_and_withdrawals() {
    GivenProjectionEvents::<AccountBalance>::new()
        .event(BankingEvent::MoneyDeposited(MoneyDepositedPayload {
            account_id: "a".into(),
            amount: 100,
        }))
        .event(BankingEvent::MoneyWithdrawn(MoneyWithdrawnPayload {
            account_id: "a".into(),
            amount: 40,
        }))
        .then_state(AccountBalanceState { balance: 60 });
}

// --- overflow guard (the bug: large deposits used to wrap the balance) ---

#[test]
fn a_deposit_that_would_overflow_the_balance_is_rejected() {
    // The account already holds i64::MAX; any further positive deposit
    // would overflow the balance, so it is rejected with invalid_amount
    // instead of being accepted and corrupting the projection/snapshot.
    GivenCommandEvents::<DepositMoney>::new()
        .event(BankingEvent::MoneyDeposited(MoneyDepositedPayload {
            account_id: "a".into(),
            amount: i64::MAX,
        }))
        .when(DepositMoneyPayload {
            account_id: "a".into(),
            amount: 1,
        })
        .then_rejected("invalid_amount");
}

#[test]
fn a_deposit_reaching_exactly_i64_max_is_accepted() {
    // The boundary: (i64::MAX - 1) + 1 == i64::MAX, which does not
    // overflow, so the deposit is accepted - the guard must not
    // over-reject deposits that land exactly on the type's bound.
    GivenCommandEvents::<DepositMoney>::new()
        .event(BankingEvent::MoneyDeposited(MoneyDepositedPayload {
            account_id: "a".into(),
            amount: i64::MAX - 1,
        }))
        .when(DepositMoneyPayload {
            account_id: "a".into(),
            amount: 1,
        })
        .then_accepted(vec![EventSpec {
            event_type: "MoneyDeposited".into(),
            payload: serde_json::json!({ "account_id": "a", "amount": 1 }),
        }]);
}

#[test]
fn a_second_large_deposit_after_a_withdrawal_is_accepted_when_it_fits() {
    // A withdrawal frees headroom: after depositing i64::MAX - 1 and
    // withdrawing 1, the balance is i64::MAX - 2, so a deposit of 2
    // lands exactly on i64::MAX and is accepted - the guard accounts
    // for the whole history (deposits and withdrawals), not just the
    // incoming amount.
    GivenCommandEvents::<DepositMoney>::new()
        .event(BankingEvent::MoneyDeposited(MoneyDepositedPayload {
            account_id: "a".into(),
            amount: i64::MAX - 1,
        }))
        .event(BankingEvent::MoneyWithdrawn(MoneyWithdrawnPayload {
            account_id: "a".into(),
            amount: 1,
        }))
        .when(DepositMoneyPayload {
            account_id: "a".into(),
            amount: 2,
        })
        .then_accepted(vec![EventSpec {
            event_type: "MoneyDeposited".into(),
            payload: serde_json::json!({ "account_id": "a", "amount": 2 }),
        }]);
}

// --- defense in depth: the folds fail loudly instead of wrapping ---

#[test]
#[should_panic(expected = "balance overflow")]
fn the_projection_fold_panics_on_overflow_instead_of_wrapping() {
    // Defense in depth: the deposit decision guards this path, but if an
    // overflowing pair of events ever reached the projection fold, it
    // must panic rather than silently wrap to a negative balance (the
    // original release-build corruption).
    GivenProjectionEvents::<AccountBalance>::new()
        .event(BankingEvent::MoneyDeposited(MoneyDepositedPayload {
            account_id: "a".into(),
            amount: i64::MAX,
        }))
        .event(BankingEvent::MoneyDeposited(MoneyDepositedPayload {
            account_id: "a".into(),
            amount: 1,
        }))
        .then_state(AccountBalanceState { balance: 0 });
}

#[test]
#[should_panic(expected = "balance overflow")]
fn the_snapshot_fold_panics_on_overflow_instead_of_wrapping() {
    // The snapshot fold shares `apply_money_event` with `balance_of`, so
    // the same defense in depth applies: an impossible overflow panics
    // rather than corrupting the stored snapshot state.
    use skilj::Snapshot;
    let mut state = AccountBalanceSnapshotState::default();
    AccountBalanceSnapshot::fold(
        &mut state,
        &BankingEvent::MoneyDeposited(MoneyDepositedPayload {
            account_id: "a".into(),
            amount: i64::MAX,
        }),
    );
    AccountBalanceSnapshot::fold(
        &mut state,
        &BankingEvent::MoneyDeposited(MoneyDepositedPayload {
            account_id: "a".into(),
            amount: 1,
        }),
    );
}
