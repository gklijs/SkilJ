//! Real-network-free tests for `access_control::verify_and_extract_subject`,
//! using a real RSA keypair, a real local `axum` server serving its JWKS,
//! and real JWTs signed with `jsonwebtoken::encode` (docs/architecture.md
//! [§6](../../docs/architecture.md#idp-trust-configuration)). Genuine I/O (unlike this crate's own pure-function tests), so a
//! dedicated harness rather than `#[test] fn ... { pure_call() }` - a
//! real server, not a mock, since `verify_and_extract_subject` genuinely
//! fetches the JWKS document over HTTP via `reqwest`.
//!
//! The RSA keypair below was generated once, locally, purely to serve as
//! a fixed test fixture - `openssl genrsa 2048` plus a small script
//! computing the matching JWK `n`/`e` from the public modulus/exponent.
//! Never used for anything but these tests.

use jsonwebtoken::{EncodingKey, Header};
use serde_json::json;
use skilj_core::access_control::{
    verify_and_extract_subject, verify_jwt, IdpConfig, JwksCache, SigningAlgorithm,
};
use skilj_core::error::SkiljRejection;

const TEST_PRIVATE_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQDPHVFsUHiWXSbG
/TCig1cTQHNT6FnoYoZtMEjvDiQArsOL/dFoM9pmGRM9CfEtQGNum4TsimPtgJec
awfdPnW0uJCRlIF9wGmYdh2mYNBKw8jqxwp664Gd5uqH5L6A4pN8bfGO7+2niD6p
8t0cNeyYOd0PusbAEDcpzCUZmr6KQyM5i8/wk5oO98gntp+ZpMjUZabAD6R8DyhM
IZmV645jo5NPJG7zuSz+3dmKkNY0/GXz8YwvZ2swqmmOANRZHHfN1vgP2ycK02WZ
4yihx6EiuQCDseddBw+xit9KSvSq6GwmwnV1qVpMVNlSGGOeVX7v7JQ3z/BNbQ85
5p6s/FjhAgMBAAECggEAFu8fKghLIhNUjOpSbVxv0vDrFFqBQitOyV50ZQxCzlSL
0L+dZZWAVJfoOnUUYLdli0TrVioI4K7Bmw97AnO9IvLhB03TfPJGfxxtMhQ8XFsL
r3u03GGhq7N7OusIcUslm7ys5/AHd+qtTbJX65zJAx49LVW4VmI1SYqSfSBWgway
8uGYaXyCfwuxQ+xB4fQd6llm/+9dqS+U36LVSMWgEmVjceorYFhPVLfuX4A1wHjF
mDl40AwPBqzVbOIzFDMDikk4heFi6wlt6N3LGDtyBUUuzEg5TBhyiirvNvTjW+4V
Z4MZs3tez+IqM0+F4EsgAEQUU12YQxa4lobm8/zgZQKBgQD81FMzymNR6xWhUSwY
4RtkVntfMBOMp1rVGcVyBxOLKxEXF6ctk2rV38krfUI50h/lWzrbpl+zJvEe8D1H
vZjYj28sL3wf0CSnPYUeGANTxrW1dTiz1HVzzChfbAEWj3fsVrlghNcnHBkDDhqz
L/rPEfp//fB0SyLAEAJt87cgFwKBgQDRtjtH1gIkGn5GCS3u0FAbxV+qrUlTvu4t
Di1GcEw32jootQQSMZN1PxEvLuehaBlaASEL2OZzZlQ4q60LV1Jisvd7wqv5EYnG
o+sKtrCS5iXKfkxqTmg+JS7OZazggyvgBnv4GXT0US6/G4nw7C9JaS2jyOvPGIPS
K8dsWDIxxwKBgQCgr4FBxTticPqKUECqf0cdeilm0fNazXJZRcvLMNwm8vQlrQ6/
VJXt4BDG5xEUFovXBShfOVpRTkqo0x7fXYyq9l49wuAsh+kDsYHNIo3azMvny9yB
zmHnerWeD9KROBWLy4J96W+kl6L94hTuFWxd9psyhX4xKx+m2YXxw5d7eQKBgFB2
I86PHOkvRQ2oDfiX8nSFSQxaSk0Yb5fX3aUuBwBS+YeO1E4KuXH9zaEV1QeHwlpX
Ho/GG71hIKVRsSYtzc1Sr0PL0GHSydLuJ4tHxv3F0fAcf0M2bCaT656DQk4t5dKh
ikUJt2baEx59+XH3nLkE4t75gwhFdqZX5775I+EXAoGAfnpHlLZdGW48rl9Cl887
hRDjXDm/gP/ljCrvxxiWselEgaLj2o4NiT28QAfq7KgtOIpAeLAGzIBP6vkE7KFp
nAF+t4gRpooXXSI5oXCBcGI9a26q68UV3iDEmQGiP8kVHOsdzcOKY0qk1ulNAIV4
fU919gnTKorSq3FdV6zGZ8s=
-----END PRIVATE KEY-----
";

/// A second, entirely different keypair - only its private half is used,
/// to sign a JWT the server's own published JWKS (built from
/// `TEST_PRIVATE_KEY_PEM`'s public half) can never verify.
const OTHER_PRIVATE_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQC6IZrUe8JMpf2I
I+vgQgvXaUC7Xv17Q0iv+nZt32D5RGW4cQ36yvk+9eUV4tNdWwW2/XWECcBFdcVW
UzNkLBiRQzjdL/tvL5xglq1pVeFDPwJKFqH/0qKhBwUNWhNtern/jeQGAuPrg41C
gIc118gAEoNlfD0NyhAHeJ96hYX4xxrTFFKKCbxzE6FJho7B38I+qfe5WDUwVCq3
deNks41Hyq33HsKZFNQwyM/zZ5VfI2NF8J1PBGadCxp1z19ecErkQU+tRM4NDLPm
xl8EikhZzHkNpMafleUsb0kvuesiG235m43NjX2ZTPLI7R42fFtzt6hEx2wjGxM1
xzTCC6XjAgMBAAECggEAGb4cE9cqAD/U2MdfEB0SVjCQa1mv5SRhITWau4dxeggj
qWa5cD4ySqrnjCda5EZ6e9yCLEjM9s5bBJ1tNiWDIFQTwUOpmq8TCajNQwxFo29L
ecO3lBIlu++kmzwiA7o9j0KojsxHiYMgPlpYWPIHDzuAQMD2ELopjV75b5CX/tgN
6hNQ0JBafJoyP+g+eIfBUdEKVDTqGMLq00y8nSg2FXUNlWtCd+ACjT6+2rXuTGiE
Q7MXUkHQBPJd2fXlfqIbn8zb6nN9U9UNOkvXq2mXXsk0+pwqMmUJB3ZR7dvIVXl6
Ni5nNxYULrtWpneuivr/i4ICQzmmECIsDfoWvjCZQQKBgQD1aHWyWdXHRQxc+yDw
M8z9oDdfCPpwxukQFicIqMlJSyEkPC32CiwQyuGyagro257GuA0iCZziCf7Bi+nY
sRL2+RS8fHmvzLQ1RaPZLVIOyKqZeh4HAFvvQEpYTBGwlWUAswSnOj4mMtwAUZG5
I7CHs2ZiM5EOU0Wx8J783gzNfwKBgQDCKjCBzTRSzv9kGwlAidSUcowC9m6JDYqi
s59LbdOUQ79egRLrppBZR5bJqx6Ca9OstBeXI0EK0rLK5UWR2MIJhxCtpWZZ68YM
xQfOKlVLLiaDDi8rqouoS4NZKNyzK7q6j1PeD26n7ZJ2JLT0eckLYHim2fhri11I
aVyBUOvhnQKBgFAQDV3raxBA2aC4GW3kKHuSOp5ZqoMCkeS6pW9wyYKM7ToKHCCJ
/whXeDyh1f9ULz+7qiUxp6ojAqcYQ2l7k6lZZ8d6gKS3Dw/WMXdYDs5d7zJ1Ibi9
CEFM4zRdVOQcSUBqJxl7qe0CaL393qHdH+mVwNBG7IsU5ccAro3mz5x3AoGBAInz
dcFTbaCEJ5oVR26OPvY1qFqWghRoBZ7xpfTulAvcUoQviqTZE+gK4AxqwuOA/sTO
s5ATYSvyZUuYt+QWsE4ao3PsdxreVDlQZ+pH04/1uzEUC9mnc1BgTnMzgBLgt+vC
16CHMGSpe4zrKZIlUPz/TtmlNkYan21KRoouV1lVAoGBAKLBmfRdI5qGP7M+68pp
P+D7xgRaEhjv4pUIHj4lDEdB2COtPfrv9cgMcOMhxeBtipkKjU94eFuUuKgqfqkw
4i7u1+idsqCphvQoYCTnwydZi8sC7xDYhg/mr9jbWuG944rwwlkJ5avkpKYKOY7t
UWJLfBV4jkvwPqQDX4FXKl2G
-----END PRIVATE KEY-----
";

const TEST_MODULUS_N: &str = "zx1RbFB4ll0mxv0wooNXE0BzU-hZ6GKGbTBI7w4kAK7Di_3RaDPaZhkTPQnxLUBjbpuE7Ipj7YCXnGsH3T51tLiQkZSBfcBpmHYdpmDQSsPI6scKeuuBnebqh-S-gOKTfG3xju_tp4g-qfLdHDXsmDndD7rGwBA3KcwlGZq-ikMjOYvP8JOaDvfIJ7afmaTI1GWmwA-kfA8oTCGZleuOY6OTTyRu87ks_t3ZipDWNPxl8_GML2drMKppjgDUWRx3zdb4D9snCtNlmeMoocehIrkAg7HnXQcPsYrfSkr0quhsJsJ1dalaTFTZUhhjnlV-7-yUN8_wTW0POeaerPxY4Q";
const TEST_EXPONENT_E: &str = "AQAB";
const TEST_KID: &str = "test-key-1";
const TEST_ISSUER: &str = "https://idp.example.test/";
/// The `aud` this deployment's tokens carry - `IdpConfig` requires one.
const TEST_AUDIENCE: &str = "skilj-test-client";

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new().expect("failed to build a tokio runtime for jwt tests")
    })
}

/// Spins up a real local HTTP server serving one JWKS document (built
/// from `TEST_MODULUS_N`/`TEST_EXPONENT_E` under `TEST_KID`) on an
/// ephemeral port, and returns its `/jwks.json` URL. The spawned task
/// outlives the test (never explicitly stopped) - each test binds its
/// own fresh port, so nothing collides.
async fn serve_jwks() -> String {
    serve_jwks_counting(std::time::Duration::ZERO, Default::default()).await
}

/// `serve_jwks`, but each response is held back by `delay` and counted in
/// `fetches` - lets a test keep a refetch in flight while other callers
/// arrive, and see how many fetches actually went out.
async fn serve_jwks_counting(
    delay: std::time::Duration,
    fetches: std::sync::Arc<std::sync::atomic::AtomicUsize>,
) -> String {
    let jwks = json!({
        "keys": [{
            "kty": "RSA",
            "use": "sig",
            "alg": "RS256",
            "kid": TEST_KID,
            "n": TEST_MODULUS_N,
            "e": TEST_EXPONENT_E,
        }]
    });
    let app = axum::Router::new().route(
        "/jwks.json",
        axum::routing::get(move || {
            let jwks = jwks.clone();
            let fetches = fetches.clone();
            async move {
                fetches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::time::sleep(delay).await;
                axum::Json(jwks)
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind an ephemeral port for the JWKS test server");
    let addr = listener
        .local_addr()
        .expect("a bound listener always has a local address");
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("the JWKS test server stopped unexpectedly");
    });
    format!("http://{addr}/jwks.json")
}

fn idp_config(jwks_url: &str) -> IdpConfig {
    IdpConfig::new(
        jwks_url
            .parse()
            .expect("the test server's own URL is well-formed"),
        TEST_ISSUER,
        TEST_AUDIENCE,
        SigningAlgorithm::Rs256,
    )
}

/// Signs a JWT with `TEST_PRIVATE_KEY_PEM` (unless `signing_key_pem`
/// says otherwise - see `verify_and_extract_subject_rejects_a_bad_signature`),
/// `exp` one hour out unless `expires_in_the_past` - real signing, real
/// expiry, exercising `jsonwebtoken::decode`'s own validation for real
/// rather than mocking it away.
fn sign_jwt(
    subject_claim: &str,
    subject_value: &str,
    kid: &str,
    issuer: &str,
    signing_key_pem: &str,
    expires_in_the_past: bool,
) -> String {
    let mut header = Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some(kid.to_string());
    let exp = if expires_in_the_past {
        jiff::Timestamp::now() - jiff::SignedDuration::from_hours(1)
    } else {
        jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)
    };
    let claims = json!({
        subject_claim: subject_value,
        "iss": issuer,
        "aud": TEST_AUDIENCE,
        "exp": exp.as_second(),
    });
    let key = EncodingKey::from_rsa_pem(signing_key_pem.as_bytes())
        .expect("the test private key PEM is well-formed");
    jsonwebtoken::encode(&header, &claims, &key).expect("signing a well-formed JWT never fails")
}

#[test]
fn verify_and_extract_subject_succeeds_for_a_validly_signed_jwt() {
    runtime().block_on(async {
        let jwks_url = serve_jwks().await;
        let config = idp_config(&jwks_url);
        let cache = JwksCache::new(config.jwks_endpoint.clone());
        let jwt = sign_jwt(
            "sub",
            "user-123",
            TEST_KID,
            TEST_ISSUER,
            TEST_PRIVATE_KEY_PEM,
            false,
        );

        let subject = verify_and_extract_subject(&jwt, &config, &cache)
            .await
            .unwrap();
        assert_eq!(subject, "user-123");
    });
}

/// docs/architecture.md §135: `valid_until` is the token's `exp` plus the
/// 60s leeway verification allows - what a websocket is closed at.
#[test]
fn verify_jwt_reports_when_the_token_stops_being_valid() {
    runtime().block_on(async {
        let jwks_url = serve_jwks().await;
        let config = idp_config(&jwks_url);
        let cache = JwksCache::new(config.jwks_endpoint.clone());
        let jwt = sign_jwt(
            "sub",
            "user-123",
            TEST_KID,
            TEST_ISSUER,
            TEST_PRIVATE_KEY_PEM,
            false,
        );
        let exp = jsonwebtoken::dangerous::insecure_decode::<serde_json::Value>(&jwt)
            .unwrap()
            .claims["exp"]
            .as_u64()
            .unwrap();

        let verified = verify_jwt(&jwt, &config, &cache).await.unwrap();
        assert_eq!(verified.subject, "user-123");
        assert_eq!(
            verified.valid_until,
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(exp + 60)
        );
    });
}

#[test]
fn verify_and_extract_subject_respects_a_configured_subject_claim() {
    runtime().block_on(async {
        let jwks_url = serve_jwks().await;
        let config = idp_config(&jwks_url).with_subject_claim("email");
        let cache = JwksCache::new(config.jwks_endpoint.clone());
        let jwt = sign_jwt(
            "email",
            "user@example.com",
            TEST_KID,
            TEST_ISSUER,
            TEST_PRIVATE_KEY_PEM,
            false,
        );

        let subject = verify_and_extract_subject(&jwt, &config, &cache)
            .await
            .unwrap();
        assert_eq!(subject, "user@example.com");
    });
}

#[test]
fn verify_and_extract_subject_rejects_a_bad_signature() {
    runtime().block_on(async {
        let jwks_url = serve_jwks().await;
        let config = idp_config(&jwks_url);
        let cache = JwksCache::new(config.jwks_endpoint.clone());
        // Signed with a different key than the one the server's JWKS
        // publishes under this kid - the signature can never verify.
        let jwt = sign_jwt(
            "sub",
            "user-123",
            TEST_KID,
            TEST_ISSUER,
            OTHER_PRIVATE_KEY_PEM,
            false,
        );

        let err = verify_and_extract_subject(&jwt, &config, &cache)
            .await
            .unwrap_err();
        assert_eq!(err.code(), "jwt_verification_failed");
    });
}

#[test]
fn verify_and_extract_subject_rejects_an_expired_jwt() {
    runtime().block_on(async {
        let jwks_url = serve_jwks().await;
        let config = idp_config(&jwks_url);
        let cache = JwksCache::new(config.jwks_endpoint.clone());
        let jwt = sign_jwt(
            "sub",
            "user-123",
            TEST_KID,
            TEST_ISSUER,
            TEST_PRIVATE_KEY_PEM,
            true,
        );

        let err = verify_and_extract_subject(&jwt, &config, &cache)
            .await
            .unwrap_err();
        assert_eq!(err.code(), "jwt_verification_failed");
    });
}

#[test]
fn verify_and_extract_subject_rejects_a_wrong_issuer() {
    runtime().block_on(async {
        let jwks_url = serve_jwks().await;
        let config = idp_config(&jwks_url);
        let cache = JwksCache::new(config.jwks_endpoint.clone());
        let jwt = sign_jwt(
            "sub",
            "user-123",
            TEST_KID,
            "https://a-different-idp.example.test/",
            TEST_PRIVATE_KEY_PEM,
            false,
        );

        let err = verify_and_extract_subject(&jwt, &config, &cache)
            .await
            .unwrap_err();
        assert_eq!(err.code(), "jwt_verification_failed");
    });
}

/// docs/architecture.md §111: a token whose `nbf` (not before) is still
/// in the future isn't valid yet (RFC 7519 §4.1.5) - refused, not
/// accepted early. A token with no `nbf` at all is still fine.
#[test]
fn verify_and_extract_subject_rejects_a_token_not_yet_valid() {
    runtime().block_on(async {
        let jwks_url = serve_jwks().await;
        let config = idp_config(&jwks_url);
        let cache = JwksCache::new(config.jwks_endpoint.clone());
        let now = jiff::Timestamp::now();
        let sign = |nbf: jiff::Timestamp| {
            let mut header = Header::new(jsonwebtoken::Algorithm::RS256);
            header.kid = Some(TEST_KID.to_string());
            let claims = json!({
                "sub": "user-123",
                "iss": TEST_ISSUER,
                "aud": TEST_AUDIENCE,
                "exp": (now + jiff::SignedDuration::from_hours(2)).as_second(),
                "nbf": nbf.as_second(),
            });
            let key = EncodingKey::from_rsa_pem(TEST_PRIVATE_KEY_PEM.as_bytes())
                .expect("the test private key PEM is well-formed");
            jsonwebtoken::encode(&header, &claims, &key)
                .expect("signing a well-formed JWT never fails")
        };

        let err = verify_and_extract_subject(
            &sign(now + jiff::SignedDuration::from_hours(1)),
            &config,
            &cache,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), "jwt_verification_failed");

        let subject = verify_and_extract_subject(
            &sign(now - jiff::SignedDuration::from_mins(1)),
            &config,
            &cache,
        )
        .await
        .unwrap();
        assert_eq!(subject, "user-123");
    });
}

/// Signs a valid-in-every-other-way JWT whose `aud` claim is `aud`
/// verbatim (`None` leaves the claim out).
fn sign_jwt_with_audience(aud: Option<serde_json::Value>) -> String {
    let mut header = Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some(TEST_KID.to_string());
    let mut claims = json!({
        "sub": "user-123",
        "iss": TEST_ISSUER,
        "exp": (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second(),
    });
    if let Some(aud) = aud {
        claims["aud"] = aud;
    }
    let key = EncodingKey::from_rsa_pem(TEST_PRIVATE_KEY_PEM.as_bytes())
        .expect("the test private key PEM is well-formed");
    jsonwebtoken::encode(&header, &claims, &key).expect("signing a well-formed JWT never fails")
}

/// docs/architecture.md §81: the same IdP, issuer and signing key issue
/// tokens to every application registered there. A token issued to a
/// different application - or one with no audience at all - must not be
/// accepted as this deployment's user.
#[test]
fn verify_and_extract_subject_rejects_a_token_for_another_audience() {
    runtime().block_on(async {
        let jwks_url = serve_jwks().await;
        let config = idp_config(&jwks_url);
        let cache = JwksCache::new(config.jwks_endpoint.clone());

        for aud in [
            Some(json!("some-other-app")),
            Some(json!(["some-other-app", "yet-another-app"])),
            None,
        ] {
            let jwt = sign_jwt_with_audience(aud.clone());
            let err = verify_and_extract_subject(&jwt, &config, &cache)
                .await
                .unwrap_err();
            assert_eq!(err.code(), "jwt_verification_failed", "aud = {aud:?}");
        }
    });
}

#[test]
fn verify_and_extract_subject_accepts_any_configured_audience() {
    runtime().block_on(async {
        let jwks_url = serve_jwks().await;
        let config = idp_config(&jwks_url).with_additional_audience("skilj-cli");
        let cache = JwksCache::new(config.jwks_endpoint.clone());

        for aud in [
            json!(TEST_AUDIENCE),
            json!("skilj-cli"),
            json!(["some-other-app", TEST_AUDIENCE]),
        ] {
            let jwt = sign_jwt_with_audience(Some(aud.clone()));
            let subject = verify_and_extract_subject(&jwt, &config, &cache)
                .await
                .unwrap_or_else(|e| panic!("aud = {aud}: {e}"));
            assert_eq!(subject, "user-123");
        }
    });
}

/// docs/architecture.md §82: a JWKS endpoint that accepts the connection
/// and never answers must fail the fetch within the cache's timeout, and
/// release the single-flight lock so later lookups aren't stuck behind it.
#[test]
fn a_stalled_jwks_endpoint_fails_the_fetch_instead_of_hanging() {
    runtime().block_on(async {
        let jwks_url =
            serve_jwks_counting(std::time::Duration::from_secs(3600), Default::default()).await;
        let config = idp_config(&jwks_url);
        let cache = JwksCache::new(config.jwks_endpoint.clone())
            .with_fetch_timeout(std::time::Duration::from_millis(200));
        let jwt = sign_jwt(
            "sub",
            "user-123",
            TEST_KID,
            TEST_ISSUER,
            TEST_PRIVATE_KEY_PEM,
            false,
        );

        let bound = std::time::Duration::from_secs(5);
        let first = tokio::time::timeout(bound, verify_and_extract_subject(&jwt, &config, &cache))
            .await
            .expect("the first lookup hung on the stalled JWKS endpoint")
            .unwrap_err();
        assert_eq!(first.code(), "jwks_fetch_failed");

        // The lock was released: a second miss inside the minimum refetch
        // interval answers at once rather than queueing forever.
        let second = tokio::time::timeout(bound, verify_and_extract_subject(&jwt, &config, &cache))
            .await
            .expect("the second lookup was stuck behind the first fetch")
            .unwrap_err();
        assert_eq!(second.code(), "unknown_signing_key");
    });
}

/// The reactive-refresh path ([docs/architecture.md §6](../../docs/architecture.md#idp-trust-configuration)): a `kid` the
/// cache has never seen triggers exactly one JWKS refetch before giving
/// up - still `None` afterward here, since the test server never
/// publishes a key under this `kid` at all.
#[test]
fn verify_and_extract_subject_rejects_an_unknown_kid_even_after_refetch() {
    runtime().block_on(async {
        let jwks_url = serve_jwks().await;
        let config = idp_config(&jwks_url);
        let cache = JwksCache::new(config.jwks_endpoint.clone());
        let jwt = sign_jwt(
            "sub",
            "user-123",
            "no-such-kid",
            TEST_ISSUER,
            TEST_PRIVATE_KEY_PEM,
            false,
        );

        let err = verify_and_extract_subject(&jwt, &config, &cache)
            .await
            .unwrap_err();
        assert_eq!(err.code(), "unknown_signing_key");
    });
}

/// Callers arriving while a refetch is already in flight wait for it
/// instead of being turned away by the refetch rate limit. Before, the
/// first cache miss stamped the "last refetch" time and started the
/// fetch, and every other miss during that fetch saw a refetch "too
/// recent" and got `unknown_signing_key` - so a cold start, or an IdP key
/// rotation, rejected every concurrent request until the fetch finished.
/// The slow endpoint keeps the fetch in flight while the others arrive.
#[test]
fn concurrent_cold_cache_lookups_all_succeed_off_one_refetch() {
    runtime().block_on(async {
        let fetches = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let jwks_url =
            serve_jwks_counting(std::time::Duration::from_millis(200), fetches.clone()).await;
        let config = idp_config(&jwks_url);
        let cache = JwksCache::new(config.jwks_endpoint.clone());
        let jwt = sign_jwt(
            "sub",
            "user-123",
            TEST_KID,
            TEST_ISSUER,
            TEST_PRIVATE_KEY_PEM,
            false,
        );

        let results = futures_util::future::join_all(
            (0..8).map(|_| verify_and_extract_subject(&jwt, &config, &cache)),
        )
        .await;
        for result in results {
            assert_eq!(result.unwrap(), "user-123");
        }
        assert_eq!(fetches.load(std::sync::atomic::Ordering::SeqCst), 1);
    });
}

/// Known keys must be revalidated too: removing a compromised key at
/// the IdP must stop tokens signed with it on already-running instances.
#[test]
fn expired_cached_keys_refresh_and_fail_closed() {
    runtime().block_on(async {
        use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
        let mode = Arc::new(AtomicUsize::new(0));
        let fetches = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().route("/jwks.json", axum::routing::get({
            let mode = mode.clone(); let fetches = fetches.clone();
            move || { let mode = mode.clone(); let fetches = fetches.clone(); async move {
                fetches.fetch_add(1, Ordering::SeqCst);
                let value = match mode.load(Ordering::SeqCst) {
                    0 => json!({"keys": [{"kty":"RSA", "use":"sig", "alg":"RS256", "kid":TEST_KID, "n":TEST_MODULUS_N, "e":TEST_EXPONENT_E}]}),
                    1 => json!({"keys": []}),
                    _ => return (axum::http::StatusCode::SERVICE_UNAVAILABLE, axum::Json(json!({"keys":[]}))),
                };
                (axum::http::StatusCode::OK, axum::Json(value))
            }}
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = idp_config(&format!("http://{}/jwks.json", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let removed_cache = JwksCache::new(config.jwks_endpoint.clone()).with_max_age(std::time::Duration::from_secs(5));
        let outage_cache = JwksCache::new(config.jwks_endpoint.clone()).with_max_age(std::time::Duration::from_secs(5));
        let jwt = sign_jwt("sub", "user-123", TEST_KID, TEST_ISSUER, TEST_PRIVATE_KEY_PEM, false);
        for cache in [&removed_cache, &outage_cache] {
            verify_jwt(&jwt, &config, cache).await.unwrap();
        }
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        tokio::time::sleep(std::time::Duration::from_millis(5100)).await;
        mode.store(1, Ordering::SeqCst);
        // Concurrent expiry checks share one refresh and never return
        // the key removed by that successful refresh.
        for result in futures_util::future::join_all((0..8).map(|_| verify_jwt(&jwt, &config, &removed_cache))).await {
            assert_eq!(result.unwrap_err().code(), "unknown_signing_key");
        }
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
        mode.store(2, Ordering::SeqCst);
        assert_eq!(verify_jwt(&jwt, &config, &outage_cache).await.unwrap_err().code(), "jwks_fetch_failed");
        assert_eq!(verify_jwt(&jwt, &config, &outage_cache).await.unwrap_err().code(), "unknown_signing_key");
        assert_eq!(fetches.load(Ordering::SeqCst), 4);
        server.abort();
    });
}

#[allow(
    dead_code,
    reason = "the integration test calls the same operation as the standalone example's CLI"
)]
#[path = "../examples/reject_duplicate_proposal.rs"]
mod proposal_maintenance;

#[test]
fn maintenance_uses_the_authenticated_admin_and_preserves_owner_scope() {
    use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
    use skilj_core::approvals::{CommandApprovalPolicy, CommandProposalStatus};
    use skilj_core::bootstrap::ContextCreator;
    use skilj_core::db;
    use skilj_core::event_store::{BoundedContext, BoundedContextStatus};
    use skilj_core::shared::generate_token_id;

    runtime().block_on(async {
        let Some(url) = skilj_test_support::database_url("proposal_maintenance").await else { return };
        let pool = db::connect(&url).await.unwrap();
        db::migrate(&pool).await.unwrap();
        let now = jiff::Timestamp::now();
        let context = BoundedContext {
            name: "recovery_test".into(),
            status: BoundedContextStatus::Active,
            created_at: now,
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &context).await.unwrap();
        let seed_role = |subject: &'static str, name: &'static str, level| {
            let pool = &pool;
            let context = &context;
            async move {
                let role = Role {
                    identity_subject_key: None,
                    id: generate_token_id(),
                    external_subject: subject.into(),
                    name: name.into(),
                    superadmin: false,
                    status: RoleStatus::Active,
                    created_at: now,
                    revoked_at: None,
                };
                db::insert_role(pool, &role).await.unwrap();
                let mapping = RoleAccessMapping {
                    role: role.clone(),
                    bounded_context: context.clone(),
                    level,
                    can_read_sensitive: false,
                    scope: Some("A".to_string()),
                    capabilities: Default::default(),
                    delegable: Default::default(),
                    status: RoleStatus::Active,
                    created_at: now,
                    revoked_at: None,
                };
                db::insert_role_access_mapping(pool, &mapping).await.unwrap();
                role
            }
        };
        let admin = seed_role("settler", "Approver", AccessLevel::Admin).await;
        seed_role("non-admin", "Approver", AccessLevel::Read).await;
        seed_role("wrong-role", "Other", AccessLevel::Admin).await;
        sqlx::raw_sql(
            r#"INSERT INTO bc_recovery_test.command_types
                (name, schema, schema_version, rest_trigger_allowed, owner_tag_key, tag_mappings)
             VALUES ('Transfer', '{}', 1, true, 'owner', '[{"key":"owner","field":"owner","blind":false}]');
             INSERT INTO bc_recovery_test.command_proposals
                (id, command_type_name, payload, metadata_version, metadata_client_id,
                 metadata_created_at, status, created_at, tags)
             VALUES ('scope-a', 'Transfer', '{"owner":"A"}', 1, 'client', now(), 'pending', now(),
                     '[{"key":"owner","value":"A"}]'),
                    ('scope-b', 'Transfer', '{"owner":"B"}', 1, 'client', now(), 'pending', now(),
                     '[{"key":"owner","value":"B"}]')"#
        ).execute(&pool).await.unwrap();
        db::set_command_approval_policy(
            &pool, &context.name, "Transfer",
            Some(&CommandApprovalPolicy::new(Some("Approver".to_string()), None)),
        ).await.unwrap();
        let jwks = serve_jwks().await;
        let config = idp_config(&jwks).with_subject_claim("uid");
        let token = |subject, issuer| sign_jwt("uid", subject, TEST_KID, issuer, TEST_PRIVATE_KEY_PEM, false);
        let settle = |credential: String, id: &'static str| {
            let pool = &pool;
            let config = &config;
            let name = &context.name;
            async move {
                proposal_maintenance::settle(pool, config, &credential, name, id, "legacy duplicate").await
            }
        };
        assert_eq!(settle(token("non-admin", TEST_ISSUER), "scope-a")
            .await.unwrap_err().code(), "grant_not_active");
        assert_eq!(settle(token("wrong-role", TEST_ISSUER), "scope-a")
            .await.unwrap_err().code(), "insufficient_approval_role");
        assert_eq!(settle(token("settler", "https://other.example.test/"), "scope-a")
            .await.unwrap_err().code(), "jwt_verification_failed");
        assert_eq!(settle(sign_jwt_with_audience(Some(json!("other"))), "scope-a")
            .await.unwrap_err().code(), "jwt_verification_failed");
        for id in ["scope-b", "missing"] {
            assert_eq!(settle(token("settler", TEST_ISSUER), id)
                .await.unwrap_err().code(), "command_proposal_not_found");
        }
        assert_eq!(settle(token("settler", TEST_ISSUER), "scope-a")
            .await.unwrap(), CommandProposalStatus::Rejected);
        let a = db::get_command_proposal(&pool, &context.name, "scope-a").await.unwrap().unwrap();
        let b = db::get_command_proposal(&pool, &context.name, "scope-b").await.unwrap().unwrap();
        assert_eq!(a.decided_by_role_id.as_deref(), Some(admin.id.as_str()));
        assert_eq!(b.status, CommandProposalStatus::Pending);
        assert!(b.decided_by_role_id.is_none());
    });
}
