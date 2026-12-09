pub const BOUNDED_CONTEXT: &str = "banking";
#[derive(Debug, Clone, ::serde::Serialize, ::serde::Deserialize, ::schemars::JsonSchema)]
pub struct MoneyDepositedPayload {
    pub account_id: String,
    pub amount: i64,
}
pub struct MoneyDeposited;
#[::skilj::auto_register(BOUNDED_CONTEXT)]
impl ::skilj::EventType for MoneyDeposited {
    type Payload = MoneyDepositedPayload;
    const NAME: &'static str = "MoneyDeposited";
    fn tag_mappings() -> Vec<::skilj_core::shared::TagMapping> {
        Vec::from([::skilj_core::shared::TagMapping::new("account", "account_id")])
    }
}
#[derive(Debug, Clone, ::serde::Serialize, ::serde::Deserialize, ::schemars::JsonSchema)]
pub struct MoneyWithdrawnPayload {
    pub account_id: String,
    pub amount: i64,
}
pub struct MoneyWithdrawn;
#[::skilj::auto_register(BOUNDED_CONTEXT)]
impl ::skilj::EventType for MoneyWithdrawn {
    type Payload = MoneyWithdrawnPayload;
    const NAME: &'static str = "MoneyWithdrawn";
    fn tag_mappings() -> Vec<::skilj_core::shared::TagMapping> {
        Vec::from([::skilj_core::shared::TagMapping::new("account", "account_id")])
    }
}
#[derive(Debug, Clone, ::serde::Serialize, ::serde::Deserialize, ::schemars::JsonSchema)]
pub struct DepositMoneyPayload {
    pub account_id: String,
    pub amount: i64,
}
pub struct DepositMoney;
#[::skilj::auto_register(BOUNDED_CONTEXT)]
impl ::skilj::CommandType for DepositMoney {
    type Payload = DepositMoneyPayload;
    type Event = BankingEvent;
    const NAME: &'static str = "DepositMoney";
    fn tag_mappings() -> Vec<::skilj_core::shared::TagMapping> {
        Vec::from([::skilj_core::shared::TagMapping::new("account", "account_id")])
    }
    fn consistency_query() -> Vec<::skilj_core::shared::QueryItemMapping> {
        Vec::from([::skilj_core::shared::QueryItemMapping::nothing()])
    }
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn agent_callable() -> bool {
        true
    }
    fn description() -> Option<&'static str> {
        Some("Deposits an amount into an account. The amount must be positive.")
    }
    fn rejection_kinds() -> &'static [&'static str] {
        &["invalid_amount"]
    }
    fn decide(
        payload: &Self::Payload,
        matching_events: &[Self::Event],
    ) -> ::skilj_core::shared::CommandDecision {
        decide_deposit_money(payload, matching_events)
    }
}
#[derive(Debug, Clone, ::serde::Serialize, ::serde::Deserialize, ::schemars::JsonSchema)]
pub struct WithdrawMoneyPayload {
    pub account_id: String,
    pub amount: i64,
}
pub struct WithdrawMoney;
#[::skilj::auto_register(BOUNDED_CONTEXT)]
impl ::skilj::CommandType for WithdrawMoney {
    type Payload = WithdrawMoneyPayload;
    type Event = BankingEvent;
    const NAME: &'static str = "WithdrawMoney";
    fn tag_mappings() -> Vec<::skilj_core::shared::TagMapping> {
        Vec::from([::skilj_core::shared::TagMapping::new("account", "account_id")])
    }
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn agent_callable() -> bool {
        true
    }
    fn description() -> Option<&'static str> {
        Some(
            "Withdraws an amount from an account, when its balance covers it. The amount must be positive.",
        )
    }
    fn rejection_kinds() -> &'static [&'static str] {
        &["invalid_amount", "insufficient_funds"]
    }
    fn decide(
        payload: &Self::Payload,
        matching_events: &[Self::Event],
    ) -> ::skilj_core::shared::CommandDecision {
        decide_withdraw_money(payload, matching_events)
    }
}
pub enum BankingEvent {
    MoneyDeposited(MoneyDepositedPayload),
    MoneyWithdrawn(MoneyWithdrawnPayload),
}
impl ::skilj_core::plugin::BoundedContextEvent for BankingEvent {
    fn try_from_event(
        event: &::skilj_core::event_store::Event,
    ) -> Option<Result<Self, ::serde_json::Error>> {
        match event.event_type.name.as_str() {
            "MoneyDeposited" => {
                Some(
                    ::serde_json::from_str(&event.payload)
                        .map(BankingEvent::MoneyDeposited),
                )
            }
            "MoneyWithdrawn" => {
                Some(
                    ::serde_json::from_str(&event.payload)
                        .map(BankingEvent::MoneyWithdrawn),
                )
            }
            _ => None,
        }
    }
}
