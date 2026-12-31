//! The agent endpoint end to end (issue #229, docs/architecture.md §263):
//! skilj-demo's banking `DepositMoney` and `WithdrawMoney`, marked
//! `agent_callable` in `src/banking.skilj.toml`, listed and called as MCP
//! tools over `Skilj::agent_router()`'s Streamable HTTP transport, against
//! a real Postgres, by a JWT's Role and by a `CommandToken`. The courses
//! commands are not marked.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

mod support;

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use skilj::{IdpConfig, SigningAlgorithm, Skilj};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::db::{self, Pool};
use skilj_core::shared::generate_token_id;
use support::{
    mapping_for, mint_command_token, runtime, seed_admin, serve_jwks, sign_jwt, test_db, test_now,
    unique_name, TEST_AUDIENCE, TEST_ISSUER,
};
use tower::ServiceExt;

const BANKING: &str = skilj_demo::banking::BOUNDED_CONTEXT;
const COURSES: &str = skilj_demo::courses::BOUNDED_CONTEXT;
/// The endpoint's public URL in these tests: tokens for it carry it as
/// `aud`.
const ENDPOINT: &str = "http://localhost:8080/v1/mcp";

struct Agent {
    skilj: Skilj,
    router: axum::Router,
    pool: Pool,
    /// The reconciliation role's admin mappings, to mint tokens with.
    admin: Vec<RoleAccessMapping>,
}

/// The demo, built with the test identity provider and `ENDPOINT` as the
/// agent endpoint's URL, and its agent router.
async fn setup() -> Option<Agent> {
    let (database_url, pool) = test_db().await?;
    let admin = seed_admin(&pool).await;
    let jwks_url = serve_jwks().await;
    let (skilj, report) = skilj_demo::register(Skilj::builder(database_url))
        .reconciliation_role(admin[0].role.external_subject.clone())
        .identity_provider(IdpConfig::new(
            jwks_url.parse().unwrap(),
            TEST_ISSUER,
            TEST_AUDIENCE,
            SigningAlgorithm::Rs256,
        ))
        .agent_endpoint_url(ENDPOINT)
        .build()
        .await
        .unwrap();
    assert_eq!(report.skipped_no_access, Vec::<String>::new());
    let router = skilj.agent_router();
    Some(Agent {
        skilj,
        router,
        pool,
        admin,
    })
}

/// A fresh Role with a grant of `level` on each of `contexts`, and a JWT
/// for it carrying the endpoint's URL as `aud`.
async fn role_with(pool: &Pool, contexts: &[(&str, AccessLevel)]) -> (Role, String) {
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: unique_name("agent"),
        name: "Agent".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    for (bc, level) in contexts {
        let mapping = RoleAccessMapping {
            role: role.clone(),
            bounded_context: db::get_bounded_context(pool, bc).await.unwrap().unwrap(),
            level: *level,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(pool, &mapping)
            .await
            .unwrap();
    }
    let jwt = sign_jwt(&role.external_subject, &[ENDPOINT]);
    (role, jwt)
}

/// POSTs `body` to `/v1/mcp` with `credential` as the bearer and `headers`:
/// the status, the response headers and the body (JSON, or `Null` when
/// empty or not JSON).
async fn post(
    router: &axum::Router,
    credential: Option<&str>,
    headers: &[(&str, &str)],
    body: &str,
) -> (StatusCode, HeaderMap, Value) {
    let mut request = Request::builder()
        .method("POST")
        .uri("/v1/mcp")
        .header("content-type", "application/json");
    if let Some(credential) = credential {
        request = request.header("authorization", format!("Bearer {credential}"));
    }
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    send(router, request.body(Body::from(body.to_string())).unwrap()).await
}

async fn send(router: &axum::Router, request: Request<Body>) -> (StatusCode, HeaderMap, Value) {
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        headers,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn list() -> String {
    json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).to_string()
}

fn call(name: &str, arguments: Value) -> String {
    json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call",
           "params": {"name": name, "arguments": arguments}})
    .to_string()
}

/// The names `tools/list` answers `credential`.
async fn listed(router: &axum::Router, credential: &str) -> Vec<String> {
    let (status, _, answer) = post(router, Some(credential), &[], &list()).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    answer["result"]["tools"]
        .as_array()
        .unwrap_or_else(|| panic!("{answer}"))
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_string())
        .collect()
}

/// What `tools/call` answers `credential`: `Ok(result)` or `Err(error)`.
async fn called(
    router: &axum::Router,
    credential: &str,
    name: &str,
    arguments: Value,
) -> Result<Value, Value> {
    let (status, _, answer) = post(router, Some(credential), &[], &call(name, arguments)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    match answer.get("result") {
        Some(result) => Ok(result.clone()),
        None => Err(answer["error"].clone()),
    }
}

/// The banking events naming `account`.
async fn events_of(pool: &Pool, bounded_context: &str, account: &str) -> Vec<String> {
    db::list_events_for_bounded_context(pool, bounded_context)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.payload.contains(account))
        .map(|e| e.event_type.name)
        .collect()
}

fn has_key_anywhere(value: &Value, wanted: &str) -> bool {
    match value {
        Value::Object(o) => o
            .iter()
            .any(|(k, v)| k == wanted || has_key_anywhere(v, wanted)),
        Value::Array(a) => a.iter().any(|v| has_key_anywhere(v, wanted)),
        _ => false,
    }
}

/// (a) A Role with a write grant on banking lists exactly the two marked
/// banking commands, described with their kinds, with self-contained
/// input schemas: what `SkiljBuilder::agent_tool_definitions` gives.
#[test]
fn a_role_lists_the_marked_commands_it_may_submit() {
    runtime().block_on(async {
        let Some(agent) = setup().await else {
            return;
        };
        let (_, jwt) = role_with(&agent.pool, &[(BANKING, AccessLevel::Write)]).await;
        let (status, _, answer) = post(&agent.router, Some(&jwt), &[], &list()).await;
        assert_eq!(status, StatusCode::OK);
        let tools = answer["result"]["tools"].as_array().unwrap();
        let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["banking-DepositMoney", "banking-WithdrawMoney"]);
        assert_eq!(
            tools[0]["description"],
            skilj_core::agent_tools::tool_description(
                "Deposits an amount into an account. The amount must be positive and must not overflow the account's balance.",
                &["invalid_amount"]
            )
        );
        assert_eq!(
            tools[1]["description"],
            "Withdraws an amount from an account, when its balance covers it. The amount must \
             be positive.\n\nRejection kinds: invalid_amount, insufficient_funds."
        );
        for tool in tools {
            for key in ["$ref", "$defs", "$schema", "definitions"] {
                assert!(
                    !has_key_anywhere(&tool["inputSchema"], key),
                    "{key}: {tool}"
                );
            }
            let schema = &tool["inputSchema"];
            assert_eq!(schema["required"], json!(["payload"]));
            assert_eq!(schema["properties"]["idempotency_key"]["type"], "string");
            assert_eq!(
                schema["properties"]["payload"]["properties"]["amount"]["type"],
                "integer"
            );
        }

        let definitions = skilj_demo::register(Skilj::builder(String::new()))
            .agent_tool_definitions()
            .unwrap();
        assert_eq!(Value::Array(definitions), answer["result"]["tools"]);
        drop(agent.skilj);
    });
}

/// (b) A withdrawal over the balance is rejected with its kind; (c) a
/// deposit retried with the same idempotency key appends one event.
#[test]
fn calls_are_rejected_accepted_and_deduplicated() {
    runtime().block_on(async {
        let Some(agent) = setup().await else {
            return;
        };
        let (_, jwt) = role_with(&agent.pool, &[(BANKING, AccessLevel::Write)]).await;
        let account = unique_name("account");

        let rejected = called(
            &agent.router,
            &jwt,
            "banking-WithdrawMoney",
            json!({"payload": {"account_id": account, "amount": 500}}),
        )
        .await
        .unwrap();
        assert_eq!(rejected["isError"], true, "{rejected}");
        let content = &rejected["structuredContent"];
        assert_eq!(content["outcome"], "rejected");
        assert_eq!(content["kind"], "insufficient_funds");
        assert!(content["reason"].as_str().unwrap().contains(&account));
        assert_eq!(content["error"], content["reason"]);

        let key = unique_name("key");
        let arguments = json!({
            "payload": {"account_id": account, "amount": 100},
            "idempotency_key": key,
        });
        let first = called(
            &agent.router,
            &jwt,
            "banking-DepositMoney",
            arguments.clone(),
        )
        .await
        .unwrap();
        assert_eq!(first["isError"], false, "{first}");
        assert_eq!(first["structuredContent"]["outcome"], "accepted");
        assert_eq!(first["structuredContent"]["deduplicated"], false);
        assert!(first["structuredContent"]["correlation_id"].is_string());
        let second = called(&agent.router, &jwt, "banking-DepositMoney", arguments)
            .await
            .unwrap();
        assert_eq!(second["structuredContent"]["outcome"], "accepted");
        assert_eq!(
            second["structuredContent"]["deduplicated"], true,
            "{second}"
        );
        assert_eq!(
            second["structuredContent"]["triggered_event_sequences"],
            first["structuredContent"]["triggered_event_sequences"]
        );
        assert_eq!(
            events_of(&agent.pool, BANKING, &account).await,
            ["MoneyDeposited"]
        );

        // A payload that doesn't match the schema is refused with its code.
        let refused = called(
            &agent.router,
            &jwt,
            "banking-DepositMoney",
            json!({"payload": {"account_id": account}}),
        )
        .await
        .unwrap();
        assert_eq!(refused["isError"], true);
        assert_eq!(
            refused["structuredContent"]["code"],
            "payload_does_not_match_schema"
        );
        // Arguments that aren't {payload, idempotency_key?}: -32602.
        let invalid = called(
            &agent.router,
            &jwt,
            "banking-DepositMoney",
            json!({"payload": "{}"}),
        )
        .await
        .unwrap_err();
        assert_eq!(invalid["code"], -32602);
    });
}

/// (d) Unmarked commands are neither listed nor callable; (e) nor is a
/// marked command the caller has no grant for; (h) nor anything for a
/// read-level grant. Nothing is decided for any of these calls.
#[test]
fn what_a_caller_can_t_see_isn_t_callable() {
    runtime().block_on(async {
        let Some(agent) = setup().await else {
            return;
        };
        let (_, courses_jwt) = role_with(&agent.pool, &[(COURSES, AccessLevel::Write)]).await;
        assert!(listed(&agent.router, &courses_jwt).await.is_empty());
        let course = unique_name("course");
        let error = called(
            &agent.router,
            &courses_jwt,
            "courses-OpenCourse",
            json!({"payload": {"course_id": course, "capacity": 3}}),
        )
        .await
        .unwrap_err();
        assert_eq!(error["code"], -32602, "{error}");
        assert!(events_of(&agent.pool, COURSES, &course).await.is_empty());

        let account = unique_name("account");
        let deposit = json!({"payload": {"account_id": account, "amount": 5}});
        let error = called(
            &agent.router,
            &courses_jwt,
            "banking-DepositMoney",
            deposit.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(error["code"], -32602);

        let (_, reader_jwt) = role_with(&agent.pool, &[(BANKING, AccessLevel::Read)]).await;
        assert!(listed(&agent.router, &reader_jwt).await.is_empty());
        let error = called(&agent.router, &reader_jwt, "banking-DepositMoney", deposit)
            .await
            .unwrap_err();
        assert_eq!(error["code"], -32602);
        assert!(events_of(&agent.pool, BANKING, &account).await.is_empty());
    });
}

/// (f) A CommandToken lists and calls only its own command type; a wrong
/// secret and a revoked token are unauthenticated.
#[test]
fn a_command_token_sees_only_its_own_command() {
    runtime().block_on(async {
        let Some(agent) = setup().await else {
            return;
        };
        let banking = mapping_for(&agent.admin, BANKING);
        let token = mint_command_token(&agent.pool, banking, BANKING, "WithdrawMoney").await;
        assert_eq!(
            listed(&agent.router, &token).await,
            ["banking-WithdrawMoney"]
        );
        let account = unique_name("account");
        let withdrawn = called(
            &agent.router,
            &token,
            "banking-WithdrawMoney",
            json!({"payload": {"account_id": account, "amount": 1}}),
        )
        .await
        .unwrap();
        assert_eq!(withdrawn["structuredContent"]["kind"], "insufficient_funds");
        let error = called(
            &agent.router,
            &token,
            "banking-DepositMoney",
            json!({"payload": {"account_id": account, "amount": 1}}),
        )
        .await
        .unwrap_err();
        assert_eq!(error["code"], -32602);

        let (id, _) = token.split_once('.').unwrap();
        let (status, _, _) = post(&agent.router, Some(&format!("{id}.wrong")), &[], &list()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        db::revoke_access_token(&agent.pool, id, test_now())
            .await
            .unwrap();
        let (status, _, _) = post(&agent.router, Some(&token), &[], &list()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    });
}

/// (g) The transport: authentication before anything, the Origin rule, the
/// protocol version, bodies, methods, notifications, and OAuth discovery.
#[test]
fn the_transport_follows_streamable_http() {
    runtime().block_on(async {
        let Some(agent) = setup().await else {
            return;
        };
        let router = &agent.router;
        let (_, jwt) = role_with(&agent.pool, &[(BANKING, AccessLevel::Write)]).await;
        let metadata_url = "http://localhost:8080/.well-known/oauth-protected-resource/v1/mcp";
        let initialize = |version: &str| {
            json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                   "params": {"protocolVersion": version, "capabilities": {},
                              "clientInfo": {"name": "test", "version": "1"}}})
            .to_string()
        };
        let ping = json!({"jsonrpc": "2.0", "id": 3, "method": "ping"}).to_string();

        for body in [list(), initialize("2025-06-18"), ping.clone()] {
            let (status, headers, _) = post(router, None, &[], &body).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
            assert_eq!(
                headers["www-authenticate"],
                format!("Bearer resource_metadata=\"{metadata_url}\"").as_str()
            );
            for bad in ["not.a.jwt", "Basic dTpw"] {
                let mut request = Request::builder()
                    .method("POST")
                    .uri("/v1/mcp")
                    .header(
                        "authorization",
                        if bad.starts_with("Basic") {
                            bad.to_string()
                        } else {
                            format!("Bearer {bad}")
                        },
                    );
                request = request.header("content-type", "application/json");
                let (status, _, _) =
                    send(router, request.body(Body::from(body.clone())).unwrap()).await;
                assert_eq!(status, StatusCode::UNAUTHORIZED, "{bad} {body}");
            }
        }
        // A bad JWT is a presented, rejected credential.
        let (_, headers, _) = post(router, Some("not.a.jwt"), &[], &ping).await;
        assert_eq!(
            headers["www-authenticate"],
            format!("Bearer resource_metadata=\"{metadata_url}\", error=\"invalid_token\"")
                .as_str()
        );

        let (status, _, answer) = post(router, Some(&jwt), &[], &initialize("2025-06-18")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(answer["result"]["protocolVersion"], "2025-06-18");
        assert!(answer["result"]["instructions"]
            .as_str()
            .unwrap()
            .contains("idempotency_key"));
        let (_, _, answer) = post(router, Some(&jwt), &[], &initialize("1900-01-01")).await;
        assert_eq!(
            answer["result"]["protocolVersion"],
            "2025-11-25"
        );

        let (status, _, _) = post(
            router,
            Some(&jwt),
            &[("origin", "http://localhost:3000")],
            &ping,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, _, _) = post(
            router,
            Some(&jwt),
            &[("mcp-protocol-version", "1900-01-01")],
            &ping,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _, _) = post(
            router,
            Some(&jwt),
            &[("mcp-protocol-version", "2025-11-25")],
            &ping,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _, answer) = post(router, Some(&jwt), &[], "{not json").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(answer["error"]["code"], -32700);
        let (status, _, answer) = post(
            router,
            Some(&jwt),
            &[],
            &json!({"jsonrpc": "2.0", "method": "notifications/initialized"}).to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(answer, Value::Null);
        let get = Request::builder()
            .method("GET")
            .uri("/v1/mcp")
            .header("authorization", format!("Bearer {jwt}"))
            .body(Body::empty())
            .unwrap();
        let (status, headers, _) = send(router, get).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(headers["allow"], "POST");

        // OAuth discovery: the metadata names the resource and the issuer.
        let metadata = Request::builder()
            .method("GET")
            .uri("/.well-known/oauth-protected-resource/v1/mcp")
            .body(Body::empty())
            .unwrap();
        let (status, _, answer) = send(router, metadata).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(answer["resource"], ENDPOINT);
        assert_eq!(answer["authorization_servers"], json!([TEST_ISSUER]));

        // PLAN-14: with the URL set, a JWT for GraphQL's audience alone is
        // refused here; one carrying both, as the demo server prints, works
        // at the endpoint and at GraphQL alike (OP-25).
        let subject = {
            let (role, _) = role_with(&agent.pool, &[(BANKING, AccessLevel::Admin)]).await;
            role.external_subject
        };
        let graphql_only = sign_jwt(&subject, &[TEST_AUDIENCE]);
        let (status, headers, _) = post(router, Some(&graphql_only), &[], &list()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(headers["www-authenticate"]
            .to_str()
            .unwrap()
            .contains("error=\"invalid_token\""));
        let both = sign_jwt(&subject, &[TEST_AUDIENCE, ENDPOINT]);
        assert_eq!(
            listed(router, &both).await,
            ["banking-DepositMoney", "banking-WithdrawMoney"]
        );
        let graphql = agent.skilj.graphql_router().await.unwrap();
        let query = format!(
            "query {{ queryEvents(boundedContext: {BANKING:?}, eventTypes: [\"MoneyDeposited\"]) {{ sequence }} }}"
        );
        let request = Request::builder()
            .method("POST")
            .uri("/graphql")
            .header("authorization", format!("Bearer {both}"))
            .header("content-type", "application/json")
            .body(Body::from(json!({ "query": query }).to_string()))
            .unwrap();
        let (status, _, answer) = send(&graphql, request).await;
        assert_eq!(status, StatusCode::OK);
        assert!(answer.get("errors").is_none(), "{answer}");
    });
}
