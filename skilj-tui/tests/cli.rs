//! CLI argument validation for `skilj-tui` (docs/architecture.md §292).

use clap::Parser;
use skilj_tui::cli::Args;

#[test]
fn endpoint_scheme_is_validated_at_parse_time() {
    for bad in [
        "postgres://localhost:5432/db",
        "ftp://example.com/graphql",
        "ws://localhost:3000/graphql",
        "wss://localhost:3000/graphql",
    ] {
        let parsed = Args::try_parse_from([
            "skilj-tui",
            "--endpoint",
            bad,
            "--token",
            "t",
            "--bounded-context",
            "banking",
        ]);
        assert!(parsed.is_err(), "expected {bad} to be rejected");
    }

    for (good, expected_scheme) in [
        ("http://localhost:3000/graphql", "http"),
        ("https://example.com/graphql", "https"),
    ] {
        let args = Args::try_parse_from([
            "skilj-tui",
            "--endpoint",
            good,
            "--token",
            "t",
            "--bounded-context",
            "banking",
        ])
        .unwrap_or_else(|err| panic!("expected {good} to be accepted: {err}"));
        assert_eq!(args.endpoint.scheme(), expected_scheme);
    }
}
