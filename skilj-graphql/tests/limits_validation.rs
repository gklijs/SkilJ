//! Validation bounds for `GraphqlLimits` (docs/architecture.md §136, §290).

use skilj_graphql::limits::GraphqlLimits;
use std::time::Duration;

#[test]
fn default_limits_and_disabled_pings_are_accepted() {
    assert_eq!(GraphqlLimits::default().validate(), Ok(()));

    let disabled = GraphqlLimits {
        websocket_ping_interval: None,
        ..GraphqlLimits::default()
    };
    assert_eq!(disabled.validate(), Ok(()));

    let init_max = GraphqlLimits {
        websocket_init_timeout: Duration::MAX,
        ..GraphqlLimits::default()
    };
    assert_eq!(init_max.validate(), Ok(()));
}

#[test]
fn websocket_ping_interval_accepts_positive_values_up_to_one_day() {
    let one_day = Duration::from_secs(86_400);
    for interval in [Duration::from_nanos(1), Duration::from_secs(30), one_day] {
        let limits = GraphqlLimits {
            websocket_ping_interval: Some(interval),
            ..GraphqlLimits::default()
        };
        assert_eq!(limits.validate(), Ok(()), "interval {interval:?}");
    }
}

#[test]
fn websocket_ping_interval_refuses_zero_and_hints_none() {
    let limits = GraphqlLimits {
        websocket_ping_interval: Some(Duration::ZERO),
        ..GraphqlLimits::default()
    };
    let message = limits
        .validate()
        .expect_err("zero interval must be refused");
    assert!(
        message.to_ascii_lowercase().contains("zero"),
        "expected zero explanation in: {message}"
    );
    assert!(message.contains("None"), "expected None hint in: {message}");
}

#[test]
fn websocket_ping_interval_refuses_values_above_one_day() {
    for interval in [Duration::from_secs(86_401), Duration::MAX] {
        let limits = GraphqlLimits {
            websocket_ping_interval: Some(interval),
            ..GraphqlLimits::default()
        };
        let message = limits
            .validate()
            .expect_err("interval above one day must be refused");
        assert!(
            message.contains("1 day") || message.contains("86400"),
            "expected 1-day bound in: {message}"
        );
    }
}
