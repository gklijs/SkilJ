//! A minimal worked bounded context: deposit/withdraw money into a
//! wallet. Every event and command here tags on `wallet` alone, keyed
//! by the payload's own `wallet_id` - two different wallets' commands
//! never share a tag, so `decide()` for wallet `"a"` structurally never
//! sees anything that happened to wallet `"b"`. Modeled directly on
//! skilj's own worked example (`skilj-demo/src/banking.rs`, in the main
//! skilj repository) - see docs/architecture.md there for the full
//! reasoning behind this shape.
//!
//! The shapes are declared in `src/wallet.skilj.toml`: `build.rs`
//! generates from it the payload structs (`DepositedPayload`,
//! `DepositPayload`, ...), the `EventType`/`CommandType` impls with their
//! tags, `BOUNDED_CONTEXT`, and the `WalletEvent` enum with its
//! `try_from_event`, included below. A new event or command type, or a
//! new field, goes in that file. What is written here is what a
//! `.skilj.toml` can't say: each command's `decide_<command>` function,
//! which the generated `CommandType::decide()` calls, and the `Balance`
//! projection.
//!
//! There's no separate "open wallet" step: the first `Deposit` for a
//! given `wallet_id` is what brings it into existence - `decide()`
//! folds `matching_events` (empty, the first time) to find the current
//! balance, so an unopened wallet reads as balance zero.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use skilj::{auto_register, Projection};
use skilj_core::shared::{CommandDecision, EventSpec};

include!(concat!(env!("OUT_DIR"), "/wallet_generated.rs"));

fn balance_of(matching_events: &[WalletEvent]) -> i64 {
    matching_events.iter().fold(0i64, |balance, event| match event {
        WalletEvent::Deposited(p) => balance + p.amount,
        WalletEvent::Withdrawn(p) => balance - p.amount,
    })
}

// --- commands ---

fn decide_deposit(payload: &DepositPayload, _matching_events: &[WalletEvent]) -> CommandDecision {
    if payload.amount <= 0 {
        return CommandDecision::Rejected {
            reason: "deposit amount must be positive".into(),
            kind: "invalid_amount".into(),
        };
    }
    CommandDecision::Accepted {
        events: vec![EventSpec {
            event_type: "Deposited".into(),
            payload: serde_json::json!({
                "wallet_id": payload.wallet_id,
                "amount": payload.amount,
            }),
        }],
    }
}

/// `matching_events` is already every `Deposited`/`Withdrawn` this
/// wallet has ever had, and nothing from any other wallet - the
/// whole point of tagging both the command and the events on
/// `wallet_id` alone.
fn decide_withdraw(payload: &WithdrawPayload, matching_events: &[WalletEvent]) -> CommandDecision {
    if payload.amount <= 0 {
        return CommandDecision::Rejected {
            reason: "withdrawal amount must be positive".into(),
            kind: "invalid_amount".into(),
        };
    }
    let balance = balance_of(matching_events);
    if payload.amount > balance {
        return CommandDecision::Rejected {
            reason: format!(
                "wallet {} has balance {balance}, cannot withdraw {}",
                payload.wallet_id, payload.amount
            ),
            kind: "insufficient_funds".into(),
        };
    }
    CommandDecision::Accepted {
        events: vec![EventSpec {
            event_type: "Withdrawn".into(),
            payload: serde_json::json!({
                "wallet_id": payload.wallet_id,
                "amount": payload.amount,
            }),
        }],
    }
}

// --- projection ---

#[derive(Debug, Default, Serialize, Deserialize, JsonSchema)]
pub struct BalanceState {
    pub balance: i64,
}

/// Keyed by `wallet_id` - one instance per wallet. `sync: true` so
/// reading it back always reflects the command that was just triggered,
/// no polling delay.
pub struct Balance;

#[auto_register(BOUNDED_CONTEXT)]
impl Projection for Balance {
    type State = BalanceState;
    type Event = WalletEvent;
    const NAME: &'static str = "Balance";
    fn consumed_event_types() -> Vec<&'static str> {
        vec!["Deposited", "Withdrawn"]
    }
    fn sync() -> bool {
        true
    }
    fn keys(event: &Self::Event) -> Vec<String> {
        match event {
            WalletEvent::Deposited(p) => vec![p.wallet_id.clone()],
            WalletEvent::Withdrawn(p) => vec![p.wallet_id.clone()],
        }
    }
    fn project(state: &mut Self::State, event: &Self::Event, _key: &str) {
        match event {
            WalletEvent::Deposited(p) => state.balance += p.amount,
            WalletEvent::Withdrawn(p) => state.balance -= p.amount,
        }
    }
}
