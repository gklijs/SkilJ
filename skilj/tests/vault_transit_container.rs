//! The Vault Transit provider against real Vault and real OpenBao
//! (docs/architecture.md §230), in containers: what the in-process
//! imitation in `master_key_rotation.rs` can only assume - the HTTP status
//! of each kind of refusal, a batch rewrap with a failed item,
//! `min_decryption_version`, creating and deleting keys, and a token's
//! permissions - is checked against the servers themselves, and then the
//! whole lifecycle runs end to end on them.
//!
//! Needs Docker, as the broker crates' tests do: skipped with a `skipping:`
//! line when it can't start a container, which fails CI (docs/architecture.md
//! §223).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use serde_json::{json, Value};
use skilj::{
    KeyProvider, KeyService, MasterKeyRotation, Skilj, VaultTransitProvider, WrappedDataKey,
};
use skilj_core::bootstrap::{ContextCreator, ADMIN_BOUNDED_CONTEXT_NAME};
use skilj_core::db::{self, Pool};
use skilj_core::encryption::{self, trail::RotationReason};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus};
use skilj_core::shared::generate_token_id;
use std::time::Duration;
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{
    ContainerAsync, ContainerRequest, GenericImage, ImageExt, TestcontainersError,
};

const ROOT_TOKEN: &str = "myroot";

/// How long one container startup attempt may wait for `/v1/sys/health`
/// before its container is removed and retried on a fresh ephemeral port.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(45);

/// Number of startup attempts for a container before giving up with a
/// `skipping:` line. Guards against transient WSL2 / Docker Desktop
/// port-forwarding stalls where a single ephemeral port never answers.
const MAX_START_ATTEMPTS: usize = 3;

/// Serialize container creation and readiness checks across the four tests
/// in this binary so they do not launch four servers simultaneously against
/// the same Docker daemon and port forwarder. Released as soon as a
/// container reports healthy, so the test bodies still run concurrently.
static START_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// HTTP client for health polling and admin setup: bypass any HTTP proxy,
/// never reuse idle keep-alive sockets across polls, and bound both connect
/// and total request time so a half-open forwarded port cannot hang the wait.
fn container_http_client(timeout: Duration) -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .pool_max_idle_per_host(0)
        .connect_timeout(Duration::from_secs(2))
        .timeout(timeout)
        .build()
        .expect("a reqwest client with timeouts and no proxy always builds")
}

/// Polls `GET /v1/sys/health` until the server returns 200 (unsealed, active
/// dev server), checking container exit status so an early crash fails fast
/// instead of waiting out the full startup timeout.
async fn wait_for_health(
    container: &ContainerAsync<GenericImage>,
    timeout: Duration,
) -> Result<String, String> {
    let client = container_http_client(Duration::from_secs(2));
    let deadline = tokio::time::Instant::now() + timeout;
    let mut probes = 0u32;

    loop {
        let last_error = if let Ok(host) = container.get_host().await {
            let port = match container.get_host_port_ipv4(8200).await {
                Ok(port) => Ok(port),
                Err(_) => container.get_host_port_ipv6(8200).await,
            };
            match port {
                Ok(port) => {
                    let address = format!("http://{host}:{port}");
                    match client
                        .get(format!("{address}/v1/sys/health"))
                        .header(reqwest::header::CONNECTION, "close")
                        .send()
                        .await
                    {
                        Ok(resp) if resp.status().as_u16() == 200 => return Ok(address),
                        Ok(resp) => format!("HTTP {}", resp.status()),
                        Err(err) => err.to_string(),
                    }
                }
                Err(err) => format!("port mapping unavailable: {err}"),
            }
        } else {
            "container host unavailable".to_string()
        };

        probes = probes.saturating_add(1);
        if probes.is_multiple_of(5) {
            if let Ok(Some(code)) = container.exit_code().await {
                return Err(format!(
                    "container exited with code {code} before becoming healthy (last probe: {last_error})"
                ));
            }
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(format!(
                "timed out after {timeout:?} waiting for /v1/sys/health (last probe: {last_error})"
            ));
        }
        tokio::time::sleep((deadline - now).min(Duration::from_millis(100))).await;
    }
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for vault_transit_container tests")
    })
}

/// A running server: Vault's or OpenBao's dev mode, root token
/// [`ROOT_TOKEN`], with Transit enabled and a key `skilj`. The container
/// lives as long as the value.
struct Server {
    address: String,
    _container: Box<dyn std::any::Any + Send>,
}

async fn finish(address: String, container: ContainerAsync<GenericImage>) -> Server {
    admin(&address, "sys/mounts/transit", json!({ "type": "transit" })).await;
    admin(
        &address,
        "transit/keys/skilj",
        json!({ "type": "aes256-gcm96" }),
    )
    .await;
    Server {
        address,
        _container: Box::new(container),
    }
}

async fn start_server(
    label: &str,
    build_image: impl Fn() -> ContainerRequest<GenericImage>,
) -> Option<Server> {
    let mut last_error = String::new();
    for attempt in 1..=MAX_START_ATTEMPTS {
        let start_guard = START_LOCK.lock().await;
        let container = match build_image().start().await {
            Ok(container) => container,
            Err(TestcontainersError::WaitContainer(err)) => {
                drop(start_guard);
                last_error = err.to_string();
                if attempt < MAX_START_ATTEMPTS {
                    eprintln!(
                        "vault_transit_container: {label} startup attempt {attempt}/{MAX_START_ATTEMPTS} failed ({last_error}); retrying"
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                continue;
            }
            Err(err) => {
                drop(start_guard);
                eprintln!(
                    "skipping: starting the {label} container failed (is Docker running?): {err}"
                );
                return None;
            }
        };

        match wait_for_health(&container, STARTUP_TIMEOUT).await {
            Ok(address) => {
                drop(start_guard);
                return Some(finish(address, container).await);
            }
            Err(err) => {
                last_error = err;
                let _ = container.rm().await;
                drop(start_guard);
                if attempt < MAX_START_ATTEMPTS {
                    eprintln!(
                        "vault_transit_container: {label} startup attempt {attempt}/{MAX_START_ATTEMPTS} failed ({last_error}); retrying"
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
    }

    eprintln!(
        "skipping: starting the {label} container failed after {MAX_START_ATTEMPTS} attempts (is Docker running?): {last_error}"
    );
    None
}

async fn vault() -> Option<Server> {
    // The image testcontainers-modules' `HashicorpVault` runs, started as a
    // plain image with `WaitFor::Nothing` so `wait_for_health` owns the
    // probe: the module's own probe asks `/sys/health`, which answers a
    // redirect, with no request timeout, and cannot remove a stalled
    // container before retrying.
    start_server("Vault", || {
        GenericImage::new("hashicorp/vault", "1.17")
            .with_exposed_port(8200.tcp())
            .with_wait_for(WaitFor::Nothing)
            .with_env_var("VAULT_DEV_ROOT_TOKEN_ID", ROOT_TOKEN)
            .with_env_var("VAULT_DEV_LISTEN_ADDRESS", "0.0.0.0:8200")
            .with_startup_timeout(STARTUP_TIMEOUT)
    })
    .await
}

async fn openbao() -> Option<Server> {
    start_server("OpenBao", || {
        GenericImage::new("openbao/openbao", "2.1.0")
            .with_exposed_port(8200.tcp())
            .with_wait_for(WaitFor::Nothing)
            .with_env_var("BAO_DEV_ROOT_TOKEN_ID", ROOT_TOKEN)
            .with_env_var("BAO_DEV_LISTEN_ADDRESS", "0.0.0.0:8200")
            .with_startup_timeout(STARTUP_TIMEOUT)
    })
    .await
}

/// A root-token write, for setting a server up.
async fn admin(address: &str, path: &str, body: Value) -> Value {
    let response = container_http_client(Duration::from_secs(15))
        .post(format!("{address}/v1/{path}"))
        .header("X-Vault-Token", ROOT_TOKEN)
        .json(&body)
        .send()
        .await
        .unwrap_or_else(|e| panic!("{path}: {e}"));
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{path}: {status} {text}");
    serde_json::from_str(&text).unwrap_or(Value::Null)
}

/// A token whose policy allows `capabilities` on `path` only.
async fn token_with(address: &str, path: &str, capabilities: &[&str]) -> String {
    let name = format!("p{}", generate_token_id());
    let policy = format!("path \"{path}\" {{ capabilities = {capabilities:?} }}");
    admin(
        address,
        &format!("sys/policies/acl/{name}"),
        json!({ "policy": policy }),
    )
    .await;
    let created = admin(address, "auth/token/create", json!({ "policies": [name] })).await;
    created["auth"]["client_token"]
        .as_str()
        .unwrap()
        .to_string()
}

/// What the provider does against one server: every assumption the
/// imitation makes.
async fn check_provider(server: &Server) {
    let vault = VaultTransitProvider::new(&server.address, "skilj", ROOT_TOKEN);
    let data_key = [42u8; 32];

    // Wrap and unwrap; the version is read from the ciphertext.
    let v1 = vault.wrap(&data_key).await.unwrap();
    assert_eq!(v1.version, 1);
    assert_eq!(vault.unwrap(&v1).await.unwrap(), data_key);

    // Rotation, and a batch rewrap with one bad item: the others are
    // rewrapped and the bad one is the key's refusal, not a failed batch.
    assert_eq!(vault.rotate().await.unwrap(), 2);
    let bad = WrappedDataKey {
        version: 1,
        ciphertext: b"vault:v1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".to_vec(),
    };
    let results = vault
        .rewrap(&[v1.clone(), bad.clone(), v1.clone()])
        .await
        .unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].as_ref().unwrap().version, 2);
    assert!(
        matches!(results[1], Err(encryption::Error::DecryptFailed)),
        "{:?}",
        results[1].as_ref().err()
    );
    assert_eq!(results[2].as_ref().unwrap().version, 2);
    // Every item failing: still per item.
    let all_bad = vault.rewrap(&[bad.clone(), bad.clone()]).await.unwrap();
    assert!(all_bad
        .iter()
        .all(|r| matches!(r, Err(encryption::Error::DecryptFailed))));
    let v2 = results[0].as_ref().unwrap().clone();
    assert_eq!(vault.unwrap(&v2).await.unwrap(), data_key);

    // The batch operations a move to another key uses (§246): one request
    // each, the wraps under the latest version, and an unwrap batch of
    // both versions with a refused ciphertext among them read per item.
    let data_keys = [[1u8; 32], [2u8; 32], [3u8; 32]];
    let wrapped = vault.wrap_batch(&data_keys).await.unwrap();
    assert_eq!(wrapped.len(), 3);
    assert!(wrapped.iter().all(|w| w.version == 2));
    let unwrapped = vault
        .unwrap_batch(&[
            v1.clone(),
            bad.clone(),
            wrapped[2].clone(),
            wrapped[0].clone(),
        ])
        .await
        .unwrap();
    assert_eq!(unwrapped[0].as_ref().unwrap(), &data_key);
    assert!(
        matches!(unwrapped[1], Err(encryption::Error::DecryptFailed)),
        "{:?}",
        unwrapped[1].as_ref().err()
    );
    assert_eq!(unwrapped[2].as_ref().unwrap(), &data_keys[2]);
    assert_eq!(unwrapped[3].as_ref().unwrap(), &data_keys[0]);
    // Every item refused: still per item.
    let all_bad = vault
        .unwrap_batch(&[bad.clone(), bad.clone()])
        .await
        .unwrap();
    assert!(all_bad
        .iter()
        .all(|r| matches!(r, Err(encryption::Error::DecryptFailed))));

    // Retiring: the server itself refuses the old version, and says so.
    vault.retire_below(2).await.unwrap();
    let retired = vault
        .unwrap_batch(&[v1.clone(), v2.clone(), bad.clone()])
        .await
        .unwrap();
    assert!(
        matches!(
            retired[0],
            Err(encryption::Error::KeyVersionRetired { version: 1 })
        ),
        "{:?}",
        retired[0].as_ref().err()
    );
    assert_eq!(retired[1].as_ref().unwrap(), &data_key);
    assert!(
        matches!(
            retired[2],
            Err(encryption::Error::KeyVersionRetired { version: 1 })
        ),
        "a refused ciphertext of a retired version reads as retired: {:?}",
        retired[2].as_ref().err()
    );
    let only_retired = vault.unwrap_batch(&[v1.clone(), v1.clone()]).await.unwrap();
    assert!(only_retired
        .iter()
        .all(|r| matches!(r, Err(encryption::Error::KeyVersionRetired { version: 1 }))));
    assert!(matches!(
        vault.unwrap(&v1).await,
        Err(encryption::Error::KeyVersionRetired { version: 1 })
    ));
    let versions = vault.versions().await.unwrap();
    assert_eq!((versions.latest, versions.min_decryption), (2, 2));

    // Another key's material: refused as the key's verdict on it.
    let other = vault.key("other-material").unwrap();
    assert!(other.create().await.unwrap(), "created");
    assert!(!other.create().await.unwrap(), "exists: not created again");
    assert!(
        !vault.create().await.unwrap(),
        "an existing key is never claimed"
    );
    assert!(matches!(
        other.unwrap(&v2).await,
        Err(encryption::Error::DecryptFailed)
    ));
    // A key that doesn't exist: refused the same way.
    let missing = vault.key("never-created").unwrap();
    assert!(matches!(
        missing.unwrap(&v2).await,
        Err(encryption::Error::DecryptFailed)
    ));
    // In a batch too: each item, as the single unwrap answers it.
    for key in [&other, &missing] {
        let refused = key.unwrap_batch(&[v2.clone(), v2.clone()]).await.unwrap();
        assert_eq!(refused.len(), 2);
        assert!(
            refused
                .iter()
                .all(|r| matches!(r, Err(encryption::Error::DecryptFailed))),
            "{}: {:?}",
            key.name(),
            refused.iter().map(|r| r.as_ref().err()).collect::<Vec<_>>()
        );
    }
    // A mount that isn't there is the server refusing the request (404),
    // not the key refusing the data keys: no verdict, for one or a batch
    // (docs/architecture.md §250).
    let unmounted =
        VaultTransitProvider::new(&server.address, "skilj", ROOT_TOKEN).mount("not-mounted");
    assert!(matches!(
        unmounted.unwrap(&v2).await,
        Err(encryption::Error::ProviderRefused { .. })
    ));
    assert!(matches!(
        unmounted.unwrap_batch(&[v2.clone(), v2.clone()]).await,
        Err(encryption::Error::ProviderRefused { .. })
    ));
    other.delete().await.unwrap();
    assert!(other.versions().await.is_err(), "deleted");

    // A token without the right is no verdict on the data key.
    let no_decrypt = token_with(&server.address, "transit/keys/skilj", &["read"]).await;
    let limited = VaultTransitProvider::new(&server.address, "skilj", no_decrypt.clone());
    assert!(matches!(
        limited.unwrap(&v2).await,
        Err(encryption::Error::ProviderRefused { .. })
    ));
    assert!(matches!(
        limited.unwrap_batch(&[v2.clone(), v2.clone()]).await,
        Err(encryption::Error::ProviderRefused { .. })
    ));
    assert!(matches!(
        limited.wrap_batch(&data_keys).await,
        Err(encryption::Error::ProviderRefused { .. })
    ));
    // One that may create but not read can't claim an existing key.
    let create_only = token_with(&server.address, "transit/keys/*", &["create", "update"]).await;
    let blind = VaultTransitProvider::new(&server.address, "skilj", create_only);
    assert!(blind.create().await.is_err(), "refused, not claimed");

    // Nothing listening: unavailable.
    let gone = VaultTransitProvider::new("http://127.0.0.1:1", "skilj", ROOT_TOKEN);
    assert!(matches!(
        gone.versions().await,
        Err(encryption::Error::ProviderUnavailable { .. })
    ));
    assert!(matches!(
        gone.unwrap_batch(std::slice::from_ref(&v2)).await,
        Err(encryption::Error::ProviderUnavailable { .. })
    ));
    assert!(matches!(
        gone.wrap_batch(&data_keys).await,
        Err(encryption::Error::ProviderUnavailable { .. })
    ));
}

#[test]
fn the_provider_against_vault() {
    runtime().block_on(async {
        let Some(server) = vault().await else {
            return;
        };
        check_provider(&server).await;
    });
}

#[test]
fn the_provider_against_openbao() {
    runtime().block_on(async {
        let Some(server) = openbao().await else {
            return;
        };
        check_provider(&server).await;
    });
}

// --- the lifecycle, end to end ---

async fn test_db(name: &str) -> Option<(String, Pool)> {
    let url = skilj_test_support::database_url(name).await?;
    let pool = match db::connect(&url).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to the test database failed: {e}");
            return None;
        }
    };
    db::migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");
    Some((url, pool))
}

async fn insert_bounded_context(pool: &Pool) -> String {
    let bc = BoundedContext {
        name: format!("customers_{}", generate_token_id()),
        status: BoundedContextStatus::Active,
        created_at: jiff::Timestamp::now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    bc.name
}

async fn wait_for(
    pool: &Pool,
    provider: &str,
    what: &str,
    done: impl Fn(&db::MasterKeyState) -> bool,
) {
    for _ in 0..600 {
        if let Some(state) = db::master_key_state(pool, provider).await.unwrap() {
            if done(&state) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "timed out waiting for {what}: {:?}",
        db::master_key_state(pool, provider).await.unwrap()
    );
}

async fn admin_events(pool: &Pool, name: &str) -> Vec<Value> {
    db::list_events_for_bounded_context(pool, ADMIN_BOUNDED_CONTEXT_NAME)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.event_type.name == name)
        .map(|e| serde_json::from_str(&e.payload).unwrap())
        .collect()
}

async fn lifecycle(server: &Server, database: &str) {
    let Some((url, pool)) = test_db(database).await else {
        return;
    };
    let provider = VaultTransitProvider::new(&server.address, "skilj", ROOT_TOKEN);
    let keys = KeyService::new(provider.clone()).with_cache(Duration::ZERO, 0);
    let name = provider.name().to_string();
    let bc = insert_bounded_context(&pool).await;
    let tenant = insert_bounded_context(&pool).await;
    let (_, _, data_key) = db::get_or_create_encryption_key(&pool, &bc, "user", "1", &keys)
        .await
        .unwrap();
    let sealed = encryption::encrypt_leaf(&data_key, "1@example.com");
    // The tenant's: a few, to be moved to its own key.
    let mut tenant_sealed = Vec::new();
    for subject in ["2", "3", "4"] {
        let (_, _, data_key) =
            db::get_or_create_encryption_key(&pool, &tenant, "user", subject, &keys)
                .await
                .unwrap();
        tenant_sealed.push((subject, encryption::encrypt_leaf(&data_key, subject)));
    }

    let (_skilj, _) = Skilj::builder(url.clone())
        .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(4))
        .key_service(keys.clone())
        .master_key_rotation(
            MasterKeyRotation::new()
                .check_interval(Duration::from_millis(100))
                .retire_after(Duration::from_secs(3600)),
        )
        .build()
        .await
        .unwrap();

    // A context of its own key, created in Vault by skilj.
    let assigned = db::assign_encryption_key(&pool, &keys, &tenant, Some("tenant-key"), true, None)
        .await
        .unwrap();
    assert!(assigned.created_by_skilj);
    let tenant_name = assigned.provider.clone();
    wait_for(&pool, &tenant_name, "the tenant's move", |s| {
        s.rewrapped_at.is_some()
    })
    .await;
    // Moved by the servers' batch decrypt and encrypt (§246): every data
    // key is the tenant key's now and opens what it sealed.
    let moved: Vec<(String, Option<String>, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT subject_value, key_provider, unreadable_since IS NOT NULL \
         FROM \"bc_{tenant}\".encryption_keys WHERE status = 'active' ORDER BY subject_value"
    )))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        moved,
        vec![
            ("2".to_string(), Some(tenant_name.clone()), false),
            ("3".to_string(), Some(tenant_name.clone()), false),
            ("4".to_string(), Some(tenant_name.clone()), false),
        ]
    );
    for (subject, ciphertext) in &tenant_sealed {
        let (_, _, data_key) =
            db::get_or_create_encryption_key(&pool, &tenant, "user", subject, &keys)
                .await
                .unwrap();
        assert_eq!(
            encryption::decrypt_leaf(&data_key, ciphertext).unwrap(),
            *subject
        );
    }
    let rewrapped = admin_events(&pool, "EncryptionDataKeysRewrapped").await;
    let rewrapped: Vec<&Value> = rewrapped
        .iter()
        .filter(|e| e["bounded_context"] == tenant.as_str())
        .collect();
    assert_eq!(rewrapped.len(), 1, "{rewrapped:?}");
    assert_eq!(
        (
            rewrapped[0]["rewrapped"].clone(),
            rewrapped[0]["unreadable"].clone()
        ),
        (json!(3), json!(0))
    );

    // A leak response on the default key: rotated, rewrapped in Vault,
    // and the old version refused by Vault itself.
    db::rotate_master_key(
        &pool,
        keys.provider(),
        None,
        db::Rotation::Rotate(RotationReason::Requested),
        true,
        None,
        None,
    )
    .await
    .unwrap();
    wait_for(&pool, &name, "the retirement", |s| {
        s.version == 2 && s.retired_below == 2
    })
    .await;
    let versions = provider.versions().await.unwrap();
    assert_eq!(versions.min_decryption, 2, "Vault itself refuses version 1");
    let (_, _, again) = db::get_or_create_encryption_key(&pool, &bc, "user", "1", &keys)
        .await
        .unwrap();
    assert_eq!(
        encryption::decrypt_leaf(&again, &sealed).unwrap(),
        "1@example.com"
    );
    assert_eq!(
        admin_events(&pool, "EncryptionMasterKeyRetired")
            .await
            .len(),
        1
    );

    // The tenant's context deleted: after the grace period - shortened
    // here - its key is deleted in Vault.
    db::hard_delete_bounded_context(&pool, &tenant)
        .await
        .unwrap();
    for _ in 0..200 {
        if let Some(state) = db::master_key_state(&pool, &tenant_name).await.unwrap() {
            if state.delete_after.is_some() {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    sqlx::query("UPDATE encryption_master_keys SET delete_after = now() WHERE provider = $1")
        .bind(&tenant_name)
        .execute(&pool)
        .await
        .unwrap();
    for _ in 0..200 {
        if !admin_events(&pool, "EncryptionKeyDeleted").await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(admin_events(&pool, "EncryptionKeyDeleted").await.len(), 1);
    assert!(
        provider
            .key("tenant-key")
            .unwrap()
            .versions()
            .await
            .is_err(),
        "deleted in Vault"
    );
}

#[test]
fn the_lifecycle_against_vault() {
    runtime().block_on(async {
        let Some(server) = vault().await else {
            return;
        };
        lifecycle(&server, "skilj_vault_lifecycle_test").await;
    });
}

#[test]
fn the_lifecycle_against_openbao() {
    runtime().block_on(async {
        let Some(server) = openbao().await else {
            return;
        };
        lifecycle(&server, "skilj_openbao_lifecycle_test").await;
    });
}
