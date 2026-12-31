//! The Streamable HTTP transport (MCP revision 2025-03-26 and later), as
//! the agent endpoint serves it (docs/architecture.md §263): one JSON-RPC
//! message per `POST`, answered with JSON - no SSE stream, no session, no
//! `Mcp-Session-Id`. Every request is authenticated on its own, by the
//! [`Backend`], before its body is parsed; `initialize` and `ping` need a
//! credential too. The body is buffered first, up to axum's default limit
//! (2 MB), as for every other skilj route.
//!
//! A `POST` is answered in this order:
//!
//! 1. An `Origin` header: `403`. Agents send none; a browser does, and the
//!    MCP transport spec asks servers to refuse what could be DNS
//!    rebinding.
//! 2. [`Backend::authenticate`]: `401` with a `WWW-Authenticate: Bearer`
//!    challenge when it fails, `500` when it can't tell.
//! 3. An `MCP-Protocol-Version` header naming a revision not in
//!    [`SUPPORTED_PROTOCOL_VERSIONS`]: `400`. No header is accepted, as the
//!    spec allows; `initialize` negotiates the revision from its body as on
//!    stdio.
//! 4. A body that isn't JSON: `400` with a JSON-RPC `-32700` error.
//! 5. [`Backend::server_for`], then [`Server::handle_message`]: `200` with
//!    the answer, or `202` with no body for a notification or a response.
//!
//! `GET` and `DELETE` answer `405` with `Allow: POST`.
//!
//! With a [`ProtectedResource`], the router also serves the OAuth
//! protected-resource metadata (RFC 9728) at
//! `/.well-known/oauth-protected-resource<path>`, credential-free, and
//! every `401` names it in its challenge's `resource_metadata`, so an
//! OAuth-capable MCP client finds the identity provider by itself.

use crate::protocol::{Server, INVALID_REQUEST, PARSE_ERROR, SUPPORTED_PROTOCOL_VERSIONS};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::sync::{Arc, LazyLock};

static REQUEST_DURATION: LazyLock<opentelemetry::metrics::Histogram<f64>> = LazyLock::new(|| {
    opentelemetry::global::meter("skilj-mcp")
        .f64_histogram("http.server.request.duration")
        .with_unit("s")
        .with_description("Duration of HTTP requests served by skilj-mcp.")
        .build()
});

async fn trace_request(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    use tracing::Instrument;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    let parent_cx = opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.extract(&opentelemetry_http::HeaderExtractor(request.headers()))
    });
    let method = request.method().to_string();
    let route = request
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map(|matched| matched.as_str().to_owned());
    let span = tracing::info_span!(
        "request",
        method = %request.method(),
        path = %request.uri().path(),
        status = tracing::field::Empty,
        otel.status_description = tracing::field::Empty,
    );
    let _ = span.set_parent(parent_cx);

    async move {
        let start = std::time::Instant::now();
        let response = next.run(request).await;
        let status = response.status();
        let span = tracing::Span::current();
        span.record("status", status.as_u16());
        if status.is_server_error() {
            span.record("otel.status_description", status.to_string());
            tracing::error!(
                status = status.as_u16(),
                "request failed with a server error"
            );
        }
        let has_route = route.is_some();
        let attrs = [
            opentelemetry::KeyValue::new("http.request.method", method),
            opentelemetry::KeyValue::new("http.response.status_code", status.as_u16() as i64),
            opentelemetry::KeyValue::new("http.route", route.unwrap_or_default()),
        ];
        REQUEST_DURATION.record(
            start.elapsed().as_secs_f64(),
            if has_route { &attrs } else { &attrs[..2] },
        );
        response
    }
    .instrument(span)
    .await
}

/// Why a request wasn't served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Failure {
    /// No credential, or one that doesn't verify: `401`.
    Unauthenticated {
        /// Whether the request presented a credential (one with the shape
        /// of one - see [`presented_credential`]) that was then rejected:
        /// the challenge says `error="invalid_token"` (RFC 6750 §3.1).
        presented: bool,
    },
    /// Something failed that isn't the caller's - a database error: `500`,
    /// logged by the backend, never a `401` that would send the caller to
    /// sign in again.
    Internal,
}

/// What authenticates a request and builds the server that answers it.
pub trait Backend: Send + Sync + 'static {
    /// Who a request comes from, once authenticated.
    type Caller: Send + Sync + 'static;

    /// The caller of a request with these headers.
    fn authenticate<'a>(
        &'a self,
        headers: &'a HeaderMap,
    ) -> BoxFuture<'a, Result<Self::Caller, Failure>>;

    /// The server that answers `message` for `caller`.
    fn server_for<'a>(
        &'a self,
        caller: &'a Self::Caller,
        message: &'a Value,
    ) -> BoxFuture<'a, Result<Server, Failure>>;
}

/// The OAuth protected resource an endpoint is (RFC 9728).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectedResource {
    /// The endpoint's public URL, as agents reach it.
    pub resource: String,
    /// The authorization servers that issue its tokens: the identity
    /// provider's issuer.
    pub authorization_servers: Vec<String>,
}

/// The credential an `Authorization` header presents: a bearer value with
/// the shape of a JWT (three dot-separated parts) or of a skilj token
/// (`<id>.<secret>`). `None` for a missing header, another scheme, or a
/// bearer value of any other shape - no authentication information at all
/// (RFC 6750 §3.1).
pub fn presented_credential(headers: &HeaderMap) -> Option<Credential<'_>> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let credential = value.strip_prefix("Bearer ")?;
    let parts: Vec<&str> = credential.split('.').collect();
    match parts.as_slice() {
        [a, b, c] if !a.is_empty() && !b.is_empty() && !c.is_empty() => {
            Some(Credential::Jwt(credential))
        }
        [id, secret] if !id.is_empty() && !secret.is_empty() => {
            Some(Credential::Token { id, secret })
        }
        _ => None,
    }
}

/// A bearer credential, by its shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Credential<'a> {
    /// Three dot-separated parts: a JWT.
    Jwt(&'a str),
    /// Two: a skilj access token.
    Token {
        /// The token's id.
        id: &'a str,
        /// The token's secret.
        secret: &'a str,
    },
}

/// The path RFC 9728 §3.1 derives the metadata's from a resource path.
const WELL_KNOWN: &str = "/.well-known/oauth-protected-resource";

struct Endpoint<B> {
    backend: Arc<B>,
    /// The `WWW-Authenticate` challenge's `resource_metadata` URL, and the
    /// metadata itself.
    protected: Option<(String, Value)>,
}

/// The metadata URL a challenge names: the resource's origin, the
/// well-known prefix, then the resource's path, proxy prefix included.
fn metadata_url(resource: &str) -> String {
    let (origin, path) = match resource.find("://") {
        Some(scheme_end) => {
            let rest = scheme_end + 3;
            match resource.get(rest..).and_then(|after| after.find('/')) {
                Some(slash) => resource.split_at(rest + slash),
                None => (resource, ""),
            }
        }
        None => ("", resource),
    };
    format!("{origin}{WELL_KNOWN}{path}")
}

/// The router serving the transport at `path` (`POST`; `GET` and `DELETE`
/// answer `405`), and, with `protected`, the protected-resource metadata
/// at `/.well-known/oauth-protected-resource<path>`. No route at the root
/// `/.well-known/oauth-protected-resource`: every `401` names the full
/// metadata URL, and the application keeps the root path for its own use.
pub fn router<B: Backend>(
    path: &str,
    backend: Arc<B>,
    protected: Option<ProtectedResource>,
) -> axum::Router {
    let protected_state = protected.as_ref().map(|p| {
        (
            metadata_url(&p.resource),
            json!({
                "resource": p.resource,
                "authorization_servers": p.authorization_servers,
                "bearer_methods_supported": ["header"],
            }),
        )
    });
    let endpoint = Arc::new(Endpoint {
        backend,
        protected: protected_state.clone(),
    });
    let mut router = axum::Router::new().route(
        path,
        post(handle::<B>)
            .get(method_not_allowed)
            .delete(method_not_allowed)
            .with_state(endpoint),
    );
    if let Some((_, metadata)) = protected_state {
        router = router.route(
            &format!("{WELL_KNOWN}{path}"),
            get(move || {
                let metadata = metadata.clone();
                async move {
                    (
                        [(header::CACHE_CONTROL, "max-age=3600")],
                        axum::Json(metadata),
                    )
                }
            }),
        );
    }
    router.layer(axum::middleware::from_fn(trace_request))
}

async fn method_not_allowed() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [(header::ALLOW, "POST")],
        axum::Json(json!({
            "error": "this endpoint answers POST only: no SSE stream, no sessions"
        })),
    )
        .into_response()
}

fn plain(status: StatusCode, message: &str) -> Response {
    (status, axum::Json(json!({ "error": message }))).into_response()
}

impl<B: Backend> Endpoint<B> {
    fn unauthenticated(&self, presented: bool) -> Response {
        let challenge = match &self.protected {
            Some((url, _)) if presented => {
                format!("Bearer resource_metadata=\"{url}\", error=\"invalid_token\"")
            }
            Some((url, _)) => format!("Bearer resource_metadata=\"{url}\""),
            None => "Bearer".to_string(),
        };
        let mut response = plain(
            StatusCode::UNAUTHORIZED,
            "a valid bearer credential is required: a JWT or a CommandToken",
        );
        // A resource the header can't hold (skilj refuses one at startup,
        // but this router takes any) still gets a challenge, a plain one.
        let value = HeaderValue::from_str(&challenge)
            .unwrap_or_else(|_| HeaderValue::from_static("Bearer"));
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, value);
        response
    }

    fn failure(&self, failure: Failure) -> Response {
        match failure {
            Failure::Unauthenticated { presented } => self.unauthenticated(presented),
            Failure::Internal => plain(StatusCode::INTERNAL_SERVER_ERROR, "internal error"),
        }
    }
}

async fn handle<B: Backend>(
    State(endpoint): State<Arc<Endpoint<B>>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if headers.contains_key(header::ORIGIN) {
        return plain(
            StatusCode::FORBIDDEN,
            "requests with an Origin header are refused: browser clients aren't supported",
        );
    }
    let caller = match endpoint.backend.authenticate(&headers).await {
        Ok(caller) => caller,
        Err(failure) => return endpoint.failure(failure),
    };
    if let Some(version) = headers.get("mcp-protocol-version") {
        let supported = version
            .to_str()
            .is_ok_and(|v| SUPPORTED_PROTOCOL_VERSIONS.contains(&v));
        if !supported {
            return plain(
                StatusCode::BAD_REQUEST,
                &format!(
                    "unsupported MCP-Protocol-Version; supported: {}",
                    SUPPORTED_PROTOCOL_VERSIONS.join(", ")
                ),
            );
        }
    }
    let message: Value = match serde_json::from_slice(&body) {
        Ok(message) => message,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": { "code": PARSE_ERROR, "message": format!("parse error: {err}") },
                })),
            )
                .into_response()
        }
    };
    if !message.is_object() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": {
                    "code": INVALID_REQUEST,
                    "message": "invalid request: a message is a JSON object (batches aren't supported)",
                },
            })),
        )
            .into_response();
    }
    let server = match endpoint.backend.server_for(&caller, &message).await {
        Ok(server) => server,
        Err(failure) => return endpoint.failure(failure),
    };
    match server.handle_message(message).await {
        Some(answer) => (StatusCode::OK, axum::Json(answer)).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Tool, ToolFuture};
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    struct Echo;

    impl Tool for Echo {
        fn name(&self) -> String {
            "echo".to_string()
        }
        fn description(&self) -> String {
            "echo".to_string()
        }
        fn input_schema(&self) -> Value {
            json!({ "type": "object" })
        }
        fn call(&self, arguments: Value) -> ToolFuture<'_> {
            Box::pin(async move { Ok(arguments) })
        }
    }

    /// Accepts `Bearer good.secret`; `Bearer down.secret` fails internally
    /// in `authenticate`, and a caller whose message asks for the
    /// `explode` method fails internally in `server_for`.
    struct Stub;

    impl Backend for Stub {
        type Caller = ();

        fn authenticate<'a>(
            &'a self,
            headers: &'a HeaderMap,
        ) -> BoxFuture<'a, Result<(), Failure>> {
            Box::pin(async move {
                match presented_credential(headers) {
                    Some(Credential::Token { id: "good", .. }) => Ok(()),
                    Some(Credential::Token { id: "down", .. }) => Err(Failure::Internal),
                    Some(_) => Err(Failure::Unauthenticated { presented: true }),
                    None => Err(Failure::Unauthenticated { presented: false }),
                }
            })
        }

        fn server_for<'a>(
            &'a self,
            _caller: &'a (),
            message: &'a Value,
        ) -> BoxFuture<'a, Result<Server, Failure>> {
            Box::pin(async move {
                if message["method"] == "explode" {
                    return Err(Failure::Internal);
                }
                Ok(Server::new("stub", "1").tool(Arc::new(Echo)))
            })
        }
    }

    fn app(protected: Option<ProtectedResource>) -> axum::Router {
        router("/v1/mcp", Arc::new(Stub), protected)
    }

    fn protected() -> ProtectedResource {
        ProtectedResource {
            resource: "https://x.example/api/v1/mcp".to_string(),
            authorization_servers: vec!["https://idp.example.test/".to_string()],
        }
    }

    async fn send(
        app: &axum::Router,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (StatusCode, HeaderMap, String) {
        let mut request = Request::builder().method(method).uri(path);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, headers, String::from_utf8(body.to_vec()).unwrap())
    }

    const GOOD: (&str, &str) = ("authorization", "Bearer good.secret");
    const PING: &str = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;

    fn challenge(headers: &HeaderMap) -> &str {
        headers
            .get(header::WWW_AUTHENTICATE)
            .unwrap()
            .to_str()
            .unwrap()
    }

    #[tokio::test]
    async fn requests_are_answered_with_json() {
        let app = app(None);
        let (status, headers, body) = send(&app, "POST", "/v1/mcp", &[GOOD], PING).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap(),
            json!({"jsonrpc": "2.0", "id": 1, "result": {}})
        );
        let (status, _, body) = send(
            &app,
            "POST",
            "/v1/mcp",
            &[GOOD],
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo","arguments":{"a":1}}}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let answer: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(answer["result"]["structuredContent"], json!({"a": 1}));
        // A notification: 202, no body.
        let (status, _, body) = send(
            &app,
            "POST",
            "/v1/mcp",
            &[GOOD],
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn every_request_is_authenticated_first() {
        let app = app(None);
        for body in [
            PING,
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
            "not json",
        ] {
            for headers in [
                &[][..],
                &[("authorization", "Bearer bad.secret")][..],
                &[("authorization", "Basic dTpw")][..],
            ] {
                let (status, response, _) = send(&app, "POST", "/v1/mcp", headers, body).await;
                assert_eq!(status, StatusCode::UNAUTHORIZED, "{body} {headers:?}");
                assert_eq!(challenge(&response), "Bearer");
            }
        }
        // A backend that can't tell: 500, not 401, in either step.
        let (status, headers, _) = send(
            &app,
            "POST",
            "/v1/mcp",
            &[("authorization", "Bearer down.secret")],
            PING,
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(headers.get(header::WWW_AUTHENTICATE).is_none());
        let (status, _, _) = send(
            &app,
            "POST",
            "/v1/mcp",
            &[GOOD],
            r#"{"jsonrpc":"2.0","id":1,"method":"explode"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn origin_versions_bodies_and_methods_are_checked() {
        let app = app(None);
        // An Origin header is refused before the credential is looked at.
        let (status, _, _) = send(
            &app,
            "POST",
            "/v1/mcp",
            &[("origin", "https://evil.example")],
            PING,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, _, _) = send(
            &app,
            "POST",
            "/v1/mcp",
            &[GOOD, ("mcp-protocol-version", "1900-01-01")],
            PING,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _, _) = send(
            &app,
            "POST",
            "/v1/mcp",
            &[
                GOOD,
                ("mcp-protocol-version", SUPPORTED_PROTOCOL_VERSIONS[1]),
            ],
            PING,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _, body) = send(&app, "POST", "/v1/mcp", &[GOOD], "not json").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let answer: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(answer["error"]["code"], PARSE_ERROR);
        assert_eq!(answer["id"], Value::Null);
        let (status, _, body) = send(&app, "POST", "/v1/mcp", &[GOOD], "[1,2]").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
            INVALID_REQUEST
        );
        for method in ["GET", "DELETE"] {
            let (status, headers, _) = send(&app, method, "/v1/mcp", &[GOOD], "").await;
            assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
            assert_eq!(headers[header::ALLOW], "POST");
        }
    }

    #[tokio::test]
    async fn the_protected_resource_metadata_is_served_and_named() {
        let app = app(Some(protected()));
        // The challenge names the metadata URL of the public resource,
        // proxy prefix included; the route served is the mounted path's.
        let url = "https://x.example/.well-known/oauth-protected-resource/api/v1/mcp";
        let (status, headers, _) = send(&app, "POST", "/v1/mcp", &[], PING).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(
            challenge(&headers),
            format!("Bearer resource_metadata=\"{url}\"")
        );
        let (_, headers, _) = send(
            &app,
            "POST",
            "/v1/mcp",
            &[("authorization", "Bearer bad.secret")],
            PING,
        )
        .await;
        assert_eq!(
            challenge(&headers),
            format!("Bearer resource_metadata=\"{url}\", error=\"invalid_token\"")
        );
        // A header that isn't a credential's shape is no credential.
        for value in ["Basic dTpw", "Bearer one", "Bearer a.b.c.d"] {
            let (_, headers, _) =
                send(&app, "POST", "/v1/mcp", &[("authorization", value)], PING).await;
            assert_eq!(
                challenge(&headers),
                format!("Bearer resource_metadata=\"{url}\""),
                "{value}"
            );
        }
        for headers in [&[][..], &[("origin", "https://elsewhere.example")][..]] {
            let (status, response, body) = send(
                &app,
                "GET",
                "/.well-known/oauth-protected-resource/v1/mcp",
                headers,
                "",
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(response[header::CACHE_CONTROL], "max-age=3600");
            assert_eq!(
                serde_json::from_str::<Value>(&body).unwrap(),
                json!({
                    "resource": "https://x.example/api/v1/mcp",
                    "authorization_servers": ["https://idp.example.test/"],
                    "bearer_methods_supported": ["header"],
                })
            );
        }
        let (status, _, _) = send(
            &app,
            "GET",
            "/.well-known/oauth-protected-resource",
            &[],
            "",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn without_a_protected_resource_there_is_no_metadata() {
        let app = app(None);
        let (status, _, _) = send(
            &app,
            "GET",
            "/.well-known/oauth-protected-resource/v1/mcp",
            &[],
            "",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    /// CODE-3: a resource no header can hold still gets a 401 with a
    /// challenge, a plain one, rather than none.
    #[tokio::test]
    async fn an_unrepresentable_resource_still_gets_a_challenge() {
        let app = app(Some(ProtectedResource {
            resource: "https://x.example/v1/mcp\n".to_string(),
            authorization_servers: vec!["https://idp.example.test/".to_string()],
        }));
        let (status, headers, _) = send(&app, "POST", "/v1/mcp", &[], PING).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(challenge(&headers), "Bearer");
    }

    #[test]
    fn metadata_urls_keep_the_resource_path() {
        assert_eq!(
            metadata_url("https://x.example/v1/mcp"),
            "https://x.example/.well-known/oauth-protected-resource/v1/mcp"
        );
        assert_eq!(
            metadata_url("http://localhost:8080/api/v1/mcp"),
            "http://localhost:8080/.well-known/oauth-protected-resource/api/v1/mcp"
        );
    }

    /// OP-23: merging the router into an application that serves its own
    /// root metadata doesn't panic on overlapping routes.
    #[tokio::test]
    async fn merging_beside_the_applications_own_root_metadata_works() {
        let app = axum::Router::new()
            .route(
                "/.well-known/oauth-protected-resource",
                get(|| async { "the application's own" }),
            )
            .merge(app(Some(protected())));
        let (status, _, body) = send(
            &app,
            "GET",
            "/.well-known/oauth-protected-resource",
            &[],
            "",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "the application's own");
    }

    #[test]
    fn credentials_are_told_apart_by_shape() {
        let headers = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::AUTHORIZATION, value.parse().unwrap());
            headers
        };
        assert_eq!(
            presented_credential(&headers("Bearer a.b.c")),
            Some(Credential::Jwt("a.b.c"))
        );
        assert_eq!(
            presented_credential(&headers("Bearer id.secret")),
            Some(Credential::Token {
                id: "id",
                secret: "secret"
            })
        );
        for value in [
            "Bearer one",
            "Bearer a.b.c.d",
            "Bearer .s",
            "Bearer a..c",
            "Basic x.y",
        ] {
            assert_eq!(presented_credential(&headers(value)), None, "{value}");
        }
        assert_eq!(presented_credential(&HeaderMap::new()), None);
    }
}
