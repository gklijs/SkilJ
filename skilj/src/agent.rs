//! Commands as AI-agent tools (issue #229, docs/architecture.md §263): the
//! tool definitions of the command types marked `agent_callable`, the
//! refusals `build()` gives for one that can't be a tool, and - behind the
//! `mcp` feature - the agent endpoint `Skilj::agent_router` mounts at
//! `/v1/mcp`.

use crate::RegisteredCommandType;
use serde_json::Value;
use std::collections::HashMap;

impl crate::SkiljBuilder {
    /// The public URL of the agent endpoint ([`Skilj::agent_router`](crate::Skilj::agent_router)) as
    /// agents reach it, e.g. `https://api.example.com/v1/mcp`
    /// (docs/architecture.md §263). Setting it turns on OAuth discovery:
    /// the endpoint serves the protected-resource metadata (RFC 9728)
    /// naming the identity provider's issuer as its authorization server,
    /// and its `401`s name that metadata. It also narrows the JWTs the
    /// endpoint accepts to those whose `aud` includes exactly this URL
    /// (tokens issued for this resource, as MCP's authorization spec
    /// requires); GraphQL keeps its own audiences. Unset, nothing about
    /// discovery is served and the endpoint accepts the identity
    /// provider's configured audiences, for clients given a static bearer
    /// header.
    ///
    /// `build()` refuses a URL that isn't absolute, isn't written in its
    /// normal form (a lowercase scheme and host, no `..`, no default port,
    /// nothing to percent-encode), has a query, a
    /// fragment or user information, isn't https (plain http only to
    /// `localhost`, `127.0.0.1` or `[::1]`), or whose path doesn't end with
    /// exactly `/v1/mcp` (`agent_endpoint_url_invalid`); a proxy prefix
    /// before it is fine. It refuses one without an
    /// [`identity_provider`](Self::identity_provider)
    /// (`agent_endpoint_needs_identity_provider`).
    #[cfg(feature = "mcp")]
    pub fn agent_endpoint_url(mut self, url: impl Into<String>) -> Self {
        self.agent_endpoint_url = Some(url.into());
        self
    }

    /// The tool definitions of the registered command types marked
    /// `agent_callable` (docs/architecture.md §263), sorted by tool name:
    /// exactly the `tools` array of the agent endpoint's `tools/list`,
    /// `[{name, description, inputSchema}]`, each `inputSchema`
    /// self-contained (no `$ref`, `$defs` or `$schema`), for an agent
    /// framework's function calling. Connects to nothing. Only the declared
    /// bounded contexts: tenants exist only at runtime. Refuses with
    /// `agent_tool_refused` what `build()` refuses about a marked command
    /// type.
    pub fn agent_tool_definitions(&self) -> Result<Vec<serde_json::Value>, skilj_core::Error> {
        if let Some(refusal) = crate::config_refusals::agent_tool_refusals(&self.command_types)
            .into_iter()
            .next()
        {
            return Err(refusal.error);
        }
        let (tools, _) = agent_tools(&self.command_types);
        Ok(tools.into_iter().map(|tool| tool.definition).collect())
    }
}

/// The path [`crate::Skilj::agent_router`] mounts the endpoint at.
#[cfg(feature = "mcp")]
pub(crate) const AGENT_ENDPOINT_PATH: &str = "/v1/mcp";

/// A command type marked `agent_callable`, with its tool definition.
pub(crate) struct AgentTool {
    #[cfg_attr(
        not(feature = "mcp"),
        expect(dead_code, reason = "only the agent endpoint, behind `mcp`, reads it")
    )]
    pub(crate) bounded_context: String,
    #[cfg_attr(
        not(feature = "mcp"),
        expect(dead_code, reason = "only the agent endpoint, behind `mcp`, reads it")
    )]
    pub(crate) name: String,
    pub(crate) definition: Value,
}

/// A marked command type that can't be a tool: its bounded context, name,
/// tool name, and why.
pub(crate) struct RefusedTool {
    pub(crate) bounded_context: String,
    pub(crate) name: String,
    pub(crate) tool_name: String,
    pub(crate) refusal: skilj_core::agent_tools::AgentToolRefusal,
}

/// The tool definitions of the marked command types, sorted by tool name,
/// and the marked command types that can't be a tool, which `build()`
/// refuses (`config_refusals`).
pub(crate) fn agent_tools(
    command_types: &HashMap<(String, String), RegisteredCommandType>,
) -> (Vec<AgentTool>, Vec<RefusedTool>) {
    let mut tools = Vec::new();
    let mut refused = Vec::new();
    for ((bc, name), t) in command_types {
        if !t.agent_callable {
            continue;
        }
        let schema: Value =
            serde_json::from_str(&t.schema).expect("a schemars schema is valid JSON");
        match skilj_core::agent_tools::tool_definition(
            bc,
            name,
            t.description,
            t.rejection_kinds,
            &schema,
        ) {
            Ok(definition) => tools.push(AgentTool {
                bounded_context: bc.clone(),
                name: name.clone(),
                definition,
            }),
            Err(refusal) => refused.push(RefusedTool {
                bounded_context: bc.clone(),
                name: name.clone(),
                tool_name: skilj_core::agent_tools::tool_name(bc, name),
                refusal,
            }),
        }
    }
    tools.sort_by(|a, b| {
        a.definition["name"]
            .as_str()
            .cmp(&b.definition["name"].as_str())
    });
    refused.sort_by(|a, b| (&a.bounded_context, &a.name).cmp(&(&b.bounded_context, &b.name)));
    (tools, refused)
}

/// Why `url` can't be the agent endpoint's public URL, if it can't: what
/// `build()` refuses with `agent_endpoint_url_invalid` (`config_refusals`).
#[cfg(feature = "mcp")]
pub(crate) fn check_endpoint_url(url: &str) -> Result<(), String> {
    let parsed = url::Url::parse(url).map_err(|e| format!("isn't an absolute URL ({e})"))?;
    // The text itself is the metadata's resource, the challenge's
    // resource_metadata and the audience a JWT must carry: it must be the
    // URL as written once normalised, with nothing a header can't hold.
    if parsed.as_str() != url {
        return Err(format!(
            "isn't in its normal form; write it as {:?}",
            parsed.as_str()
        ));
    }
    if parsed.query().is_some() {
        return Err("has a query; it must have none".into());
    }
    if parsed.fragment().is_some() {
        return Err("has a fragment; it must have none".into());
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("has user information; it must have none".into());
    }
    match parsed.scheme() {
        "https" => {}
        "http" if matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")) => {}
        "http" => {
            return Err(
                "is plain http to a host other than localhost, 127.0.0.1 or [::1]; it must \
                 be https"
                    .into(),
            )
        }
        other => return Err(format!("has the scheme {other:?}; it must be https")),
    }
    if !parsed.path().ends_with(AGENT_ENDPOINT_PATH) {
        return Err(format!(
            "must end with {AGENT_ENDPOINT_PATH}, the path agent_router() mounts, with no \
             trailing slash"
        ));
    }
    Ok(())
}

#[cfg(feature = "mcp")]
pub(crate) use endpoint::router;

#[cfg(feature = "mcp")]
mod endpoint {
    use super::AGENT_ENDPOINT_PATH;
    use crate::Skilj;
    use futures_util::future::BoxFuture;
    use serde_json::Value;
    use skilj_core::access_control::{IdpConfig, JwksCache};
    use skilj_core::db::Pool;
    use skilj_mcp::agent::{AgentCaller, MarkedCommand, SubmissionContext};
    use skilj_mcp::http::{Backend, Credential, Failure, ProtectedResource};
    use skilj_mcp::Server;
    use std::sync::Arc;

    /// The agent endpoint's authentication: a JWT verified as the GraphQL
    /// track verifies it (with the endpoint URL as its only audience when
    /// one is configured), or a `CommandToken` checked as the REST trigger
    /// checks it.
    struct AgentBackend {
        ctx: Arc<SubmissionContext>,
        pool: Pool,
        identity: Option<(IdpConfig, Arc<JwksCache>)>,
    }

    impl AgentBackend {
        async fn authenticate_headers(
            &self,
            headers: &axum::http::HeaderMap,
        ) -> Result<AgentCaller, Failure> {
            let rejected = Failure::Unauthenticated { presented: true };
            match skilj_mcp::http::presented_credential(headers) {
                None => Err(Failure::Unauthenticated { presented: false }),
                Some(Credential::Jwt(jwt)) => {
                    let (config, cache) = self.identity.as_ref().ok_or(rejected)?;
                    let verified = skilj_core::access_control::verify_jwt(jwt, config, cache)
                        .await
                        .map_err(|_| rejected)?;
                    let roles = skilj_core::db::active_roles_by_external_subject(
                        &self.pool,
                        &verified.subject,
                    )
                    .await
                    .map_err(internal)?;
                    let role = skilj_core::access_control::resolve_role_by_external_subject(
                        &verified.subject,
                        &roles,
                    )
                    .map_err(|_| rejected)?
                    .clone();
                    Ok(AgentCaller::Role(role))
                }
                Some(Credential::Token { id, secret }) => {
                    let token = skilj_core::db::get_command_token(&self.pool, id)
                        .await
                        .map_err(internal)?
                        .ok_or(rejected)?;
                    let hashed = skilj_core::shared::hash_secret(secret);
                    if !skilj_core::shared::secret_matches(&hashed, &token.secret)
                        || skilj_core::access_control::require_active(token.status).is_err()
                    {
                        return Err(rejected);
                    }
                    Ok(AgentCaller::Token(Box::new(token)))
                }
                Some(_) => Err(rejected),
            }
        }
    }

    /// A failure that isn't the caller's, logged; never its detail.
    fn internal(err: skilj_core::Error) -> Failure {
        tracing::error!(error = %err, "the agent endpoint failed to authenticate a request");
        Failure::Internal
    }

    impl Backend for AgentBackend {
        type Caller = AgentCaller;

        fn authenticate<'a>(
            &'a self,
            headers: &'a axum::http::HeaderMap,
        ) -> BoxFuture<'a, Result<AgentCaller, Failure>> {
            Box::pin(self.authenticate_headers(headers))
        }

        fn server_for<'a>(
            &'a self,
            caller: &'a AgentCaller,
            message: &'a Value,
        ) -> BoxFuture<'a, Result<Server, Failure>> {
            Box::pin(async move {
                skilj_mcp::agent::server_for(&self.ctx, caller, message)
                    .await
                    .map_err(|err| {
                        tracing::error!(error = %err, "the agent endpoint failed to list its tools");
                        Failure::Internal
                    })
            })
        }
    }

    /// The agent endpoint at `/v1/mcp` for `skilj` (see
    /// [`Skilj::agent_router`]).
    pub(crate) fn router(skilj: &Skilj) -> axum::Router {
        let ctx = Arc::new(SubmissionContext {
            pool: skilj.pool.clone(),
            dispatcher: skilj.command_dispatcher(),
            projection_dispatcher: skilj.projection_dispatcher(),
            snapshot_dispatcher: skilj.snapshot_dispatcher(),
            event_broadcaster: skilj.event_broadcaster.clone(),
            event_cache: skilj.event_cache.clone(),
            key_service: skilj.key_service.clone(),
            command_batcher: skilj.command_batcher.clone(),
            template_cache: skilj.template_cache.clone(),
            payload_limits: skilj.payload_limits,
            marked: skilj
                .agent_tools
                .iter()
                .map(|tool| MarkedCommand {
                    bounded_context: tool.bounded_context.clone(),
                    name: tool.name.clone(),
                    definition: tool.definition.clone(),
                })
                .collect(),
        });
        let url = skilj.agent_endpoint_url.clone();
        let identity = skilj.identity_provider.as_ref().map(|idp| {
            let mut config = idp.config.clone();
            // With discovery on, tokens must be issued for this resource
            // (RFC 8707): the endpoint URL is the only audience accepted
            // here; GraphQL keeps its own (docs/architecture.md §263).
            if let Some(url) = &url {
                config.audiences = vec![url.clone()];
            }
            (config, Arc::clone(&idp.cache))
        });
        let protected = url
            .zip(skilj.identity_provider.as_ref())
            .map(|(resource, idp)| ProtectedResource {
                resource,
                authorization_servers: vec![idp.config.issuer.clone()],
            });
        let backend = Arc::new(AgentBackend {
            ctx,
            pool: skilj.pool.clone(),
            identity,
        });
        skilj_mcp::http::router(AGENT_ENDPOINT_PATH, backend, protected)
    }
}

#[cfg(all(test, feature = "mcp"))]
mod tests {
    use super::check_endpoint_url;

    #[test]
    fn endpoint_urls_are_checked() {
        for ok in [
            "https://api.example.com/v1/mcp",
            "https://x.example/api/v1/mcp",
            "http://localhost:8080/v1/mcp",
            "http://127.0.0.1/v1/mcp",
            "http://[::1]:3000/v1/mcp",
        ] {
            assert_eq!(check_endpoint_url(ok), Ok(()), "{ok}");
        }
        for bad in [
            "/v1/mcp",
            "https://x.example/v1/mcp?a=1",
            "https://x.example/v1/mcp?",
            "https://x.example/v1/mcp#f",
            "https://user:pw@x.example/v1/mcp",
            "https://user@x.example/v1/mcp",
            "http://x.example/v1/mcp",
            "ftp://x.example/v1/mcp",
            "https://x.example/mcp",
            "https://x.example/v1/mcp/",
            "HTTPS://X.EXAMPLE/v1/mcp",
            "https://x.example/a/../v1/mcp",
            "https://x.example/\"q/v1/mcp",
            "https://x.example/a b/v1/mcp",
            "https://x.example:443/v1/mcp",
        ] {
            assert!(check_endpoint_url(bad).is_err(), "{bad}");
        }
        assert!(check_endpoint_url("https://X.example/v1/mcp")
            .unwrap_err()
            .contains("\"https://x.example/v1/mcp\""));
    }
}
