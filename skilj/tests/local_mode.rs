//! issue #100 - the supported local mode.
//!
//! These start a real embedded Postgres (installing it on first run), the
//! same dependency the DB-backed suites already fall back to when
//! `DATABASE_URL` is unset.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]
#![cfg(feature = "local")]

use skilj::local::LocalConfig;

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new().expect("failed to build a tokio runtime for local_mode")
    })
}

/// A test's turn among this binary's tests that start a server, and the
/// data directories it hands out, removed with everything a start or the
/// test made next to them when it drops - also when the test panics.
///
/// Turns, because a start without a port asks `postgresql_embedded` for
/// one, which binds a free port and lets it go again before the server
/// binds it: another test's start, or connection, in that gap takes it
/// ("Address already in use"). A test that panicked releases its turn
/// unwinding; the next one takes it all the same. A [`doctor_child`]
/// process runs only that test, so it needs no turn of its own.
///
/// Make it before the test's servers, so they drop, stopped, first. A
/// server whose drop doesn't stop it - the system backend's, as root, when
/// the test panics - it stops, and waits for, before removing the files
/// ([`stop_left_running`]).
struct Scratch {
    data_dirs: std::cell::RefCell<Vec<std::path::PathBuf>>,
    /// Released after the files are gone.
    _turn: std::sync::MutexGuard<'static, ()>,
}

impl Scratch {
    /// Waits for this test's turn.
    fn new() -> Self {
        static TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());
        Self {
            data_dirs: std::cell::RefCell::default(),
            _turn: TURN
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        }
    }

    /// A data directory in the system's temporary directory under a new,
    /// random name, of which nothing exists yet.
    fn data_dir(&self, label: &str) -> std::path::PathBuf {
        let data_dir = std::env::temp_dir().join(format!(
            "skilj-local-{label}-{}",
            skilj_core::shared::generate_token_id()
        ));
        for path in Self::files(&data_dir) {
            assert!(
                std::fs::symlink_metadata(&path).is_err(),
                "{} exists already",
                path.display()
            );
        }
        self.data_dirs.borrow_mut().push(data_dir.clone());
        data_dir
    }

    /// `data_dir` and what a start (either backend) or a test makes next
    /// to it.
    fn files(data_dir: &std::path::Path) -> [std::path::PathBuf; 7] {
        [
            data_dir.to_path_buf(),
            skilj::local::password_file(data_dir),
            skilj::local::lock_file(data_dir),
            skilj::local::key_file(data_dir),
            data_dir.with_extension("sockets"),
            data_dir.with_extension("log"),
            data_dir.with_extension("initpw"),
        ]
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        for data_dir in self.data_dirs.get_mut().drain(..) {
            stop_left_running(&data_dir);
            for path in Self::files(&data_dir) {
                // Not following a symlink: only what is at the path goes.
                if let Ok(metadata) = std::fs::symlink_metadata(&path) {
                    let _ = if metadata.is_dir() {
                        std::fs::remove_dir_all(&path)
                    } else {
                        std::fs::remove_file(&path)
                    };
                }
            }
        }
    }
}

/// Stops the server still running on this test's `data_dir`, and waits
/// until it has exited (CODEX-15). Signals only the process its
/// `postmaster.pid` names, and only while that process runs in `data_dir`
/// (a postmaster's working directory is its data directory), so never one
/// a stale pid file names. Without `/proc` to check that, nothing is
/// signalled.
fn stop_left_running(data_dir: &std::path::Path) {
    let Some(pid) = std::fs::read_to_string(data_dir.join("postmaster.pid"))
        .ok()
        .and_then(|pid_file| pid_file.lines().next()?.trim().parse::<u32>().ok())
    else {
        return;
    };
    let Ok(data_dir) = std::fs::canonicalize(data_dir) else {
        return;
    };
    let cwd = std::path::PathBuf::from(format!("/proc/{pid}/cwd"));
    let runs_here = || std::fs::read_link(&cwd).is_ok_and(|dir| dir == data_dir);
    if !runs_here() {
        return;
    }
    // Immediate shutdown: its files are removed straight after.
    let _ = std::process::Command::new("kill")
        .args(["-QUIT", &pid.to_string()])
        .status();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while runs_here() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// Holds `data_dir`'s turn, as another start or shutdown would.
fn hold_turn(data_dir: &std::path::Path) -> std::fs::File {
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(skilj::local::lock_file(data_dir))
        .unwrap();
    lock.lock().unwrap();
    lock
}

fn running_as_root() -> bool {
    std::process::Command::new("id")
        .arg("-u")
        .output()
        .is_ok_and(|output| String::from_utf8_lossy(&output.stdout).trim() == "0")
}

#[test]
fn a_database_name_that_cannot_be_quoted_is_refused() {
    let config = LocalConfig {
        database: "not a database".to_string(),
        ..LocalConfig::default()
    };
    assert!(config.validate().is_err());
}

#[test]
fn local_mode_starts_migrates_and_persists_across_restarts() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("persist");
        let config = LocalConfig {
            data_dir: data_dir.clone(),
            port: None,
            database: "skilj_local_test".to_string(),
            cleanup: false,
        };

        let first = skilj::local::LocalPostgres::start(config.clone())
            .await
            .expect("the embedded Postgres starts");
        assert!(first.database_url().contains("skilj_local_test"));
        let pool = skilj_core::db::connect(first.database_url()).await.unwrap();
        skilj_core::db::migrate(&pool).await.unwrap();
        pool.close().await;
        first.shutdown().await.expect("it stops");

        // Same data directory: the second start finds the initialized
        // database and its migrations, rather than re-initializing.
        let second = skilj::local::LocalPostgres::start(config)
            .await
            .expect("the embedded Postgres restarts from persisted data");
        let pool = skilj_core::db::connect(second.database_url())
            .await
            .unwrap();
        let applied: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM _sqlx_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(applied.0 > 0);
        // docs/architecture.md §226: `postgresql_embedded` turns fsync
        // off; a kept data directory must not run that way.
        let fsync: String = sqlx::query_scalar("SHOW fsync")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(fsync, "on");
        pool.close().await;
        second.shutdown().await.expect("it stops");
    });
}

#[test]
fn local_mode_can_delete_its_data_on_shutdown() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("cleanup");
        let postgres = skilj::local::LocalPostgres::start(LocalConfig {
            data_dir: data_dir.clone(),
            port: None,
            database: "skilj_cleanup_test".to_string(),
            cleanup: true,
        })
        .await
        .expect("the embedded Postgres starts");
        let password_file = skilj::local::password_file(&data_dir);
        assert!(password_file.exists());
        postgres.shutdown().await.expect("it stops");
        assert!(!data_dir.exists());
        assert!(
            !password_file.exists(),
            "the password must not outlive the data it protects"
        );
        // What the system backend's start made next to it (as root) goes
        // too; the embedded backend makes neither.
        assert!(!data_dir.with_extension("sockets").exists());
        assert!(!data_dir.with_extension("log").exists());
    });
}

/// CODEX-13: a `cleanup` shutdown or drop removes what the backend made,
/// never a `<data_dir>.sockets` or `<data_dir>.log` that was there before
/// its start. (As root, the system backend writes its log to
/// `<data_dir>.log` as `postgres`, and can't start on root's own one; so
/// there only the socket directory is checked, and no drop, which leaves
/// that server running.)
#[test]
fn a_cleanup_keeps_what_its_backend_did_not_make() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let root = running_as_root();
        let data_dir = scratch.data_dir("siblings");
        let sockets = data_dir.with_extension("sockets");
        let log = data_dir.with_extension("log");
        std::fs::create_dir_all(&sockets).unwrap();
        std::fs::write(sockets.join("keep"), "the application's").unwrap();
        if !root {
            std::fs::create_dir_all(&log).unwrap();
            std::fs::write(log.join("keep"), "the application's").unwrap();
        }
        let kept = |how: &str| {
            assert!(!data_dir.exists(), "{how} kept the data directory");
            assert!(!skilj::local::password_file(&data_dir).exists());
            assert!(
                sockets.join("keep").exists(),
                "{how} removed a socket directory its start didn't make"
            );
            if !root {
                assert!(
                    log.join("keep").exists(),
                    "{how} removed a log its start didn't make"
                );
            }
        };
        let server = skilj::local::LocalPostgres::start(config(&data_dir, "skilj_siblings", true))
            .await
            .unwrap();
        server.shutdown().await.unwrap();
        kept("a shutdown");
        if !root {
            let server =
                skilj::local::LocalPostgres::start(config(&data_dir, "skilj_siblings", true))
                    .await
                    .unwrap();
            drop(server);
            kept("a drop");
        }
    });
}

/// The login is enforced, not just configured: the URL's password gets in,
/// a wrong one and none at all do not. Applies to whichever backend this
/// process gets (embedded, or the system server when running as root).
#[test]
fn local_mode_refuses_a_login_without_the_password() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("auth");
        let postgres = skilj::local::LocalPostgres::start(LocalConfig {
            data_dir: data_dir.clone(),
            port: None,
            database: "skilj_auth_test".to_string(),
            cleanup: true,
        })
        .await
        .expect("local Postgres starts");
        let url = postgres.database_url().to_string();
        assert!(!postgres.display_url().contains(
            std::fs::read_to_string(skilj::local::password_file(&data_dir))
                .unwrap()
                .trim()
        ));

        let pool = skilj_core::db::connect(&url)
            .await
            .expect("the URL's password gets in");
        pool.close().await;

        let (before_at, after_at) = url.split_once('@').unwrap();
        let user_part = before_at.rsplit_once(':').unwrap().0;
        let wrong = format!("{user_part}:not-the-password@{after_at}");
        assert!(
            skilj_core::db::connect(&wrong).await.is_err(),
            "a wrong password must be refused"
        );
        let none = format!("{user_part}@{after_at}");
        assert!(
            skilj_core::db::connect(&none).await.is_err(),
            "no password must be refused"
        );
        postgres.shutdown().await.expect("it stops");
    });
}

fn config(data_dir: &std::path::Path, database: &str, cleanup: bool) -> LocalConfig {
    LocalConfig {
        data_dir: data_dir.to_path_buf(),
        port: None,
        database: database.to_string(),
        cleanup,
    }
}

async fn answers(postgres: &skilj::local::LocalPostgres) -> bool {
    match skilj_core::db::connect(postgres.database_url()).await {
        Ok(pool) => {
            let one: Result<i32, _> = sqlx::query_scalar("SELECT 1").fetch_one(&pool).await;
            pool.close().await;
            one.is_ok()
        }
        Err(_) => false,
    }
}

/// docs/architecture.md §259: a start while a server runs on the data
/// directory fails as in use, names the command that stops it and the
/// cause, and leaves the running server alone.
#[test]
fn a_second_start_is_refused_as_in_use_and_the_first_keeps_answering() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("in-use");
        let first = skilj::local::LocalPostgres::start(config(&data_dir, "skilj_in_use", false))
            .await
            .expect("the first start");
        let second =
            skilj::local::LocalPostgres::start(config(&data_dir, "skilj_in_use", false)).await;
        let err = second
            .err()
            .expect("a second server on the same data directory");
        assert!(matches!(err, skilj::local::Error::InUse { .. }), "{err}");
        let message = err.to_string();
        assert!(message.contains("pg_ctl stop -D"), "{message}");
        assert!(
            message.contains(&data_dir.display().to_string()),
            "{message}"
        );
        assert!(message.contains("the start failed with"), "{message}");
        // So is a start of the existing data.
        let existing =
            skilj::local::LocalPostgres::start_existing(config(&data_dir, "skilj_in_use", false))
                .await;
        assert!(matches!(existing, Err(skilj::local::Error::InUse { .. })));
        assert!(answers(&first).await, "the running server was stopped");
        first.shutdown().await.unwrap();
    });
}

/// docs/architecture.md §259, OP-28: a failed start with `cleanup` removes
/// a data directory it created and initialized, never one that existed.
#[test]
fn a_failed_start_cleans_up_only_what_it_made() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        // A port taken, so the server can't start.
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = taken.local_addr().unwrap().port();
        let created = scratch.data_dir("failed-created");
        // Not this start's (CODEX-13).
        let sockets = created.with_extension("sockets");
        std::fs::create_dir_all(&sockets).unwrap();
        std::fs::write(sockets.join("keep"), "the application's").unwrap();
        let failed = skilj::local::LocalPostgres::start(LocalConfig {
            port: Some(port),
            ..config(&created, "skilj_failed", true)
        })
        .await;
        assert!(failed.is_err());
        assert!(!created.exists(), "a directory this start created is left");
        assert!(!skilj::local::password_file(&created).exists());
        assert!(
            sockets.join("keep").exists(),
            "a failed start removed a socket directory it didn't make"
        );

        let existing = scratch.data_dir("failed-existing");
        std::fs::create_dir_all(&existing).unwrap();
        let failed = skilj::local::LocalPostgres::start(LocalConfig {
            port: Some(port),
            ..config(&existing, "skilj_failed", true)
        })
        .await;
        assert!(failed.is_err());
        assert!(existing.exists(), "a directory that existed was removed");
        drop(taken);
    });
}

/// `start_existing` creates nothing: no directory for missing data, and
/// for a missing database no database, the server it started stopped so
/// the cluster starts again at once.
#[test]
fn starting_the_existing_data_creates_nothing() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let missing = scratch.data_dir("existing-missing");
        let none = skilj::local::LocalPostgres::start_existing(config(&missing, "skilj_x", false))
            .await
            .unwrap();
        assert!(none.is_none());
        assert!(!missing.exists());
        assert!(!skilj::local::password_file(&missing).exists());

        let data_dir = scratch.data_dir("existing");
        let server = skilj::local::LocalPostgres::start(config(&data_dir, "skilj_kept", false))
            .await
            .unwrap();
        server.shutdown().await.unwrap();
        let missing_database =
            skilj::local::LocalPostgres::start_existing(config(&data_dir, "skilj_other", false))
                .await;
        assert!(
            matches!(
                missing_database,
                Err(skilj::local::Error::NoDatabase { .. })
            ),
            "{:?}",
            missing_database.err()
        );
        let existing =
            skilj::local::LocalPostgres::start_existing(config(&data_dir, "skilj_kept", false))
                .await
                .unwrap()
                .expect("the existing data");
        assert!(answers(&existing).await);
        let pool = skilj_core::db::connect(existing.database_url())
            .await
            .unwrap();
        let databases: Vec<String> = sqlx::query_scalar(
            "SELECT datname::text FROM pg_database WHERE datname LIKE 'skilj_%'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        pool.close().await;
        assert_eq!(databases, ["skilj_kept"]);
        existing.shutdown().await.unwrap();
        // Stopped: a start works straight away.
        let again = skilj::local::LocalPostgres::start(config(&data_dir, "skilj_kept", false))
            .await
            .unwrap();
        again.shutdown().await.unwrap();

        // CODEX-10: it takes its turn like a start, and a cluster removed
        // while it waited is no cluster.
        let lock = hold_turn(&data_dir);
        let waiting = tokio::spawn(skilj::local::LocalPostgres::start_existing(config(
            &data_dir,
            "skilj_kept",
            false,
        )));
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(
            !waiting.is_finished(),
            "start_existing didn't wait its turn"
        );
        assert!(!data_dir.join("postmaster.pid").exists());
        std::fs::remove_dir_all(&data_dir).unwrap();
        drop(lock);
        let none = waiting.await.unwrap().expect("no cluster is no error");
        assert!(none.is_none());
    });
}

/// OP-26: a pid file a crash left, whose process is gone, is no server.
#[test]
fn a_stale_pid_file_is_no_server() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("stale");
        let server = skilj::local::LocalPostgres::start(config(&data_dir, "skilj_stale", false))
            .await
            .unwrap();
        server.shutdown().await.unwrap();
        // A process id no process has.
        let dead = (4_000_000..4_100_000)
            .find(|pid| !std::path::Path::new(&format!("/proc/{pid}")).exists())
            .unwrap();
        std::fs::write(
            data_dir.join("postmaster.pid"),
            format!("{dead}\n{}\n", data_dir.display()),
        )
        .unwrap();
        let restarted =
            skilj::local::LocalPostgres::start(config(&data_dir, "skilj_stale", false)).await;
        match restarted {
            Ok(server) => server.shutdown().await.unwrap(),
            Err(err) => assert!(
                !matches!(err, skilj::local::Error::InUse { .. }),
                "a stale pid file read as a running server: {err}"
            ),
        }
    });
}

/// CODEX-1, OP-28: a start waits while another start holds the data
/// directory's lock, acting on nothing meanwhile; a `cleanup` shutdown
/// keeps the lock file (CODEX-10).
#[test]
fn a_start_waits_for_another_start_on_the_same_data_directory() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("turns");
        let lock = hold_turn(&data_dir);
        let start = tokio::spawn(skilj::local::LocalPostgres::start(config(
            &data_dir,
            "skilj_turns",
            true,
        )));
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(!start.is_finished(), "the start didn't wait its turn");
        assert!(!data_dir.exists(), "the start acted before its turn");
        assert!(!skilj::local::password_file(&data_dir).exists());
        drop(lock);
        let server = start.await.unwrap().expect("the start, in its turn");
        assert!(answers(&server).await);
        server.shutdown().await.unwrap();
        assert!(!data_dir.exists());
        assert!(skilj::local::lock_file(&data_dir).exists());
    });
}

/// CODEX-10, CODE-14: a `cleanup` shutdown takes the data directory's turn
/// before it stops the server, and holds it until the files are gone, so
/// no start acts on the cluster in between; the one lock file stays.
#[test]
fn a_cleanup_shutdown_waits_its_turn_and_keeps_the_lock_file() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("shutdown-turn");
        let server =
            skilj::local::LocalPostgres::start(config(&data_dir, "skilj_shutdown_turn", true))
                .await
                .unwrap();
        let url = server.database_url().to_string();
        let lock = hold_turn(&data_dir);
        let shutdown = tokio::spawn(server.shutdown());
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(!shutdown.is_finished(), "the shutdown didn't wait its turn");
        assert!(data_dir.exists());
        let pool = skilj_core::db::connect(&url)
            .await
            .expect("the server was stopped before the shutdown's turn");
        pool.close().await;
        drop(lock);
        shutdown.await.unwrap().expect("the shutdown, in its turn");
        assert!(!data_dir.exists());
        assert!(!skilj::local::password_file(&data_dir).exists());
        assert!(
            skilj::local::lock_file(&data_dir).exists(),
            "the lock file was removed"
        );
    });
}

/// CODEX-10: an embedded server dropped without `shutdown` is stopped, and
/// with `cleanup` its files are removed only when the data directory's
/// turn is free at once. (The system backend, as root, keeps its server
/// running when dropped, as before; not dropped here.)
#[test]
fn a_dropped_cleanup_server_removes_its_files_only_in_its_turn() {
    if running_as_root() {
        return;
    }
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("drop-turn");
        let server = skilj::local::LocalPostgres::start(config(&data_dir, "skilj_drop_turn", true))
            .await
            .unwrap();
        let lock = hold_turn(&data_dir);
        drop(server);
        assert!(!data_dir.join("postmaster.pid").exists(), "not stopped");
        assert!(data_dir.exists(), "removed without its turn");
        drop(lock);

        let server = skilj::local::LocalPostgres::start(config(&data_dir, "skilj_drop_turn", true))
            .await
            .unwrap();
        drop(server);
        assert!(!data_dir.exists());
        assert!(!skilj::local::password_file(&data_dir).exists());
    });
}

/// The major `postgres`'s server runs, from `server_version_num`.
async fn server_major(postgres: &skilj::local::LocalPostgres) -> u32 {
    let pool = skilj_core::db::connect(postgres.database_url())
        .await
        .unwrap();
    let number: String = sqlx::query_scalar("SHOW server_version_num")
        .fetch_one(&pool)
        .await
        .unwrap();
    pool.close().await;
    number.parse::<u32>().unwrap() / 10_000
}

fn pg_version(data_dir: &std::path::Path) -> String {
    std::fs::read_to_string(data_dir.join("PG_VERSION"))
        .unwrap()
        .trim()
        .to_string()
}

/// docs/architecture.md §266: a new data directory is created and run on
/// PostgreSQL 19 (`postgres_version`). The embedded backend only: as root,
/// local mode runs whichever system Postgres is installed.
#[test]
fn a_new_data_directory_runs_19() {
    if running_as_root() {
        return;
    }
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("new-19");
        let postgres = skilj::local::LocalPostgres::start(config(&data_dir, "skilj_new", false))
            .await
            .unwrap();
        assert_eq!(pg_version(&data_dir), "19");
        assert_eq!(server_major(&postgres).await, 19);
        postgres.shutdown().await.unwrap();
    });
}

/// docs/architecture.md §266: a data directory an earlier release created
/// on PostgreSQL 18 (pinned to 18.6.0) keeps running on 18.6.0, opened
/// unchanged, by `start` and by `start_existing`. Embedded backend only, as
/// above.
#[test]
fn an_existing_18_data_directory_stays_on_18() {
    if running_as_root() {
        return;
    }
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("kept-18");
        // The cluster an earlier release made: `postgresql_embedded` on
        // 18.6.0, with local mode's own password file.
        let password_file = skilj::local::password_file(&data_dir);
        let password = skilj::local::load_or_create_password(&password_file).unwrap();
        let mut settings = postgresql_embedded::Settings::new();
        settings.version = postgresql_embedded::VersionReq::parse("=18.6.0").unwrap();
        settings.data_dir = data_dir.clone();
        settings.password_file = password_file;
        settings.username = "postgres".to_string();
        settings.password = password;
        settings.host = "127.0.0.1".to_string();
        settings.temporary = false;
        settings.timeout = Some(std::time::Duration::from_secs(60));
        let mut earlier = postgresql_embedded::PostgreSQL::new(settings);
        earlier.setup().await.unwrap();
        earlier.start().await.unwrap();
        earlier.create_database("skilj_kept").await.unwrap();
        earlier.stop().await.unwrap();
        drop(earlier);
        assert_eq!(pg_version(&data_dir), "18");

        let postgres = skilj::local::LocalPostgres::start(config(&data_dir, "skilj_kept", false))
            .await
            .expect("an 18 data directory starts on 18");
        assert_eq!(server_major(&postgres).await, 18);
        postgres.shutdown().await.unwrap();
        assert_eq!(pg_version(&data_dir), "18");

        let existing =
            skilj::local::LocalPostgres::start_existing(config(&data_dir, "skilj_kept", false))
                .await
                .unwrap()
                .expect("the existing 18 data");
        assert_eq!(server_major(&existing).await, 18);
        existing.shutdown().await.unwrap();
        assert_eq!(pg_version(&data_dir), "18");
    });
}

/// Overlapping starts on a new data directory, without `cleanup` (OP-28):
/// whichever wins keeps answering. (Overlapping each other, not other
/// tests' starts: [`Scratch`].)
#[test]
fn overlapping_starts_leave_the_winner_running() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("overlap");
        let (a, b) = tokio::join!(
            skilj::local::LocalPostgres::start(config(&data_dir, "skilj_overlap", false)),
            skilj::local::LocalPostgres::start(config(&data_dir, "skilj_overlap", false)),
        );
        let started: Vec<_> = [a, b].into_iter().filter_map(Result::ok).collect();
        assert!(!started.is_empty(), "neither start won");
        for server in &started {
            assert!(answers(server).await, "a winner stopped answering");
        }
        for server in started {
            server.shutdown().await.unwrap();
        }
    });
}

fn no_types(builder: skilj::SkiljBuilder) -> skilj::SkiljBuilder {
    builder
}

fn no_configuration(
    _: &skilj::dev::Setup,
    builder: skilj::SkiljBuilder,
) -> Result<skilj::SkiljBuilder, Box<dyn std::error::Error>> {
    Ok(builder)
}

fn panicking_configuration(
    _: &skilj::dev::Setup,
    _: skilj::SkiljBuilder,
) -> Result<skilj::SkiljBuilder, Box<dyn std::error::Error>> {
    panic!("the application's configure panicked")
}

async fn doctor(vars: &[(&str, String)]) -> (u8, String) {
    let vars: std::collections::HashMap<String, String> = vars
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect();
    let mut out = Vec::new();
    let mut err = Vec::new();
    let status = skilj::doctor::run_with(
        ["--local".to_string()],
        |name| vars.get(name).map(std::ffi::OsString::from),
        &["wallet"],
        no_types,
        no_configuration,
        &mut out,
        &mut err,
    )
    .await;
    (
        status,
        String::from_utf8(out).unwrap() + &String::from_utf8(err).unwrap(),
    )
}

/// `doctor --local` (docs/architecture.md §259): no data is no error; a
/// server running on the data is `local_postgres_in_use`, and keeps
/// running; existing data is checked, and the server doctor started is
/// stopped again (OP-25), so a start works straight away; a setting local
/// mode refuses is `local_postgres_failed`.
#[test]
fn doctor_local_checks_the_existing_data_and_stops_its_server() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("doctor");
        let dir = data_dir.display().to_string();
        let (status, out) = doctor(&[("SKILJ_LOCAL_DATA_DIR", dir.clone())]).await;
        assert_eq!(status, 0, "{out}");
        assert!(out.contains("no local data at"), "{out}");
        assert!(!data_dir.exists());

        let settings = [
            ("SKILJ_LOCAL_DATA_DIR", dir.clone()),
            ("SKILJ_LOCAL_DATABASE", "skilj_doctor_local".to_string()),
        ];
        let server =
            skilj::local::LocalPostgres::start(config(&data_dir, "skilj_doctor_local", false))
                .await
                .unwrap();
        let (status, out) = doctor(&settings).await;
        assert_eq!(status, 1, "{out}");
        assert!(out.contains("error[local_postgres_in_use]"), "{out}");
        assert!(answers(&server).await, "doctor stopped the running server");
        server.shutdown().await.unwrap();

        let (status, out) = doctor(&settings).await;
        assert_eq!(status, 0, "{out}");
        assert!(out.contains("database checked"), "{out}");
        let again =
            skilj::local::LocalPostgres::start(config(&data_dir, "skilj_doctor_local", false))
                .await
                .expect("doctor left its server running");
        again.shutdown().await.unwrap();

        // A cluster without the database: nothing stored, exit 0, and the
        // server stopped again (CODE-2).
        let (status, out) = doctor(&[
            ("SKILJ_LOCAL_DATA_DIR", dir.clone()),
            ("SKILJ_LOCAL_DATABASE", "skilj_not_there".to_string()),
        ])
        .await;
        assert_eq!(status, 0, "{out}");
        assert!(out.contains("nothing stored to check"), "{out}");
        assert!(!data_dir.join("postmaster.pid").exists(), "{out}");

        // A panic in the application's configure, after the server
        // started: the server is stopped before it unwinds on (CODE-6).
        let vars: std::collections::HashMap<String, String> = settings
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        let panicked = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(skilj::doctor::run_with(
                    ["--local".to_string()],
                    |name| vars.get(name).map(std::ffi::OsString::from),
                    &["wallet"],
                    no_types,
                    panicking_configuration,
                    &mut Vec::new(),
                    &mut Vec::new(),
                ))
        })
        .join();
        assert!(panicked.is_err(), "the panic didn't reach the caller");
        let again =
            skilj::local::LocalPostgres::start(config(&data_dir, "skilj_doctor_local", false))
                .await
                .expect("a panicking configure left the server running");
        again.shutdown().await.unwrap();

        // Interrupted while its server starts (OP-25, CODEX-2): the server
        // is stopped all the same, and doctor exits 130.
        #[cfg(unix)]
        {
            let pid = std::process::id().to_string();
            let started = data_dir.join("postmaster.pid");
            let interrupt = async {
                while !started.exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
                let sent = std::process::Command::new("kill")
                    .args(["-INT", &pid])
                    .status()
                    .unwrap();
                assert!(sent.success());
            };
            let ((status, out), ()) = tokio::join!(doctor(&settings), interrupt);
            assert_eq!(status, 130, "{out}");
            assert!(
                out.contains("interrupted; the local Postgres it started was stopped"),
                "{out}"
            );
            let again =
                skilj::local::LocalPostgres::start(config(&data_dir, "skilj_doctor_local", false))
                    .await
                    .expect("the interrupted doctor left its server running");
            again.shutdown().await.unwrap();
        }

        // Interrupted while its server stops (CODEX-12): it stops all the
        // same, and doctor exits 130 instead of printing the report. The
        // signal comes from a thread of its own: the embedded backend's
        // stop doesn't yield to the runtime while `pg_ctl stop` runs.
        #[cfg(target_os = "linux")]
        {
            let pid = std::process::id().to_string();
            let dir = dir.clone();
            let interrupt = std::thread::spawn(move || {
                // `pg_ctl stop` on this data directory, running.
                let stopping = || {
                    std::fs::read_dir("/proc")
                        .into_iter()
                        .flatten()
                        .flatten()
                        .any(|entry| {
                            std::fs::read(entry.path().join("cmdline")).is_ok_and(|cmdline| {
                                let cmdline = String::from_utf8_lossy(&cmdline);
                                let args: Vec<&str> = cmdline.split('\0').collect();
                                args.iter().any(|arg| arg.ends_with("pg_ctl"))
                                    && args.contains(&"stop")
                                    && args.contains(&dir.as_str())
                            })
                        })
                };
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
                while !stopping() {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "doctor's server was never seen stopping"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                let sent = std::process::Command::new("kill")
                    .args(["-INT", &pid])
                    .status()
                    .unwrap();
                assert!(sent.success());
            });
            let (status, out) = doctor(&settings).await;
            interrupt.join().unwrap();
            assert_eq!(status, 130, "{out}");
            assert!(
                out.contains("interrupted; the local Postgres it started was stopped"),
                "{out}"
            );
            assert!(!out.contains("database checked"), "{out}");
            let again =
                skilj::local::LocalPostgres::start(config(&data_dir, "skilj_doctor_local", false))
                    .await
                    .expect("the interrupted doctor left its server running");
            again.shutdown().await.unwrap();
        }

        let (status, out) = doctor(&[
            ("SKILJ_LOCAL_DATA_DIR", dir.clone()),
            ("SKILJ_LOCAL_PORT", "not-a-port".to_string()),
        ])
        .await;
        assert_eq!(status, 1, "{out}");
        assert!(out.contains("error[local_postgres_failed]"), "{out}");
    });
}

/// Set for [`doctor_child`] in the process
/// `doctor_local_ends_on_a_second_interrupt_while_it_waits_its_turn` starts.
const DOCTOR_CHILD: &str = "SKILJ_LOCAL_MODE_DOCTOR_CHILD";

/// Not a test of its own: with [`DOCTOR_CHILD`] set, this process is an
/// application's `doctor --local`, run as the template's `#[tokio::main]`
/// runs it - its runtime dropped before the process exits with doctor's
/// status. Without it, does nothing.
#[test]
fn doctor_child() {
    if std::env::var_os(DOCTOR_CHILD).is_none() {
        return;
    }
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let status = runtime.block_on(skilj::doctor::run_with(
        ["--local".to_string()],
        |name| std::env::var_os(name),
        &["wallet"],
        no_types,
        no_configuration,
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    ));
    drop(runtime);
    std::process::exit(i32::from(status));
}

/// CODE-16: a second interrupt ends `doctor --local` at once, also while
/// its start waits for the data directory's turn, which another process
/// holds: nothing blocks a thread on the lock, which would keep doctor's
/// runtime from shutting down until the holder let go.
#[cfg(target_os = "linux")]
#[test]
fn doctor_local_ends_on_a_second_interrupt_while_it_waits_its_turn() {
    use std::time::{Duration, Instant};
    // Its turn too: the doctor it runs tries a start once it has the data
    // directory's turn, which this test lets go of when it fails before
    // that doctor is killed.
    let scratch = Scratch::new();
    let data_dir = scratch.data_dir("doctor-turn");
    // A cluster to start, as far as `start_existing` looks before its turn.
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::write(data_dir.join("PG_VERSION"), "18\n").unwrap();
    let lock = hold_turn(&data_dir);
    let lock_path = std::fs::canonicalize(skilj::local::lock_file(&data_dir)).unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "doctor_child", "--nocapture", "--test-threads=1"])
        .env(DOCTOR_CHILD, "1")
        .env_remove("DATABASE_URL")
        .env("SKILJ_LOCAL_DATA_DIR", &data_dir)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id().to_string();
    let proc = std::path::Path::new("/proc").join(&pid);
    // Listening for SIGINT, and its start waiting on the lock file.
    let catches_sigint = || {
        std::fs::read_to_string(proc.join("status")).is_ok_and(|status| {
            status
                .lines()
                .find_map(|line| line.strip_prefix("SigCgt:"))
                .and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok())
                .is_some_and(|mask| mask & (1 << (2 - 1)) != 0)
        })
    };
    let waits_on_lock = || {
        std::fs::read_dir(proc.join("fd"))
            .into_iter()
            .flatten()
            .flatten()
            .any(|fd| std::fs::read_link(fd.path()).is_ok_and(|target| target == lock_path))
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    while !(catches_sigint() && waits_on_lock()) {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("doctor exited before it waited its turn: {status}");
        }
        assert!(Instant::now() < deadline, "doctor never waited its turn");
        std::thread::sleep(Duration::from_millis(10));
    }
    let interrupt = || {
        let sent = std::process::Command::new("kill")
            .args(["-INT", &pid])
            .status()
            .unwrap();
        assert!(sent.success());
    };
    interrupt();
    // Time to see the first, so the second isn't read as the same one.
    std::thread::sleep(Duration::from_millis(500));
    interrupt();
    let deadline = Instant::now() + Duration::from_secs(10);
    let exited = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if Instant::now() > deadline {
            break None;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    drop(lock);
    if exited.is_none() {
        let _ = child.kill();
    }
    let output = child.wait_with_output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    let status = exited.unwrap_or_else(|| {
        panic!("doctor kept running after two interrupts, until the turn was free: {stderr}")
    });
    assert_eq!(status.code(), Some(130), "{stderr}");
    assert!(stderr.contains("interrupted twice"), "{stderr}");
}

/// `skilj::local::running_database_url`, the MCP server's `--local`
/// (docs/architecture.md §262): nothing before a server runs, a URL that
/// connects while one does, nothing once it stopped - and it starts,
/// stops and creates nothing itself.
#[test]
fn the_running_servers_url_is_found_only_while_it_runs() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("running");
        let config = config(&data_dir, "skilj_running_test", false);
        assert_eq!(skilj::local::running_database_url(&config).unwrap(), None);
        assert!(!data_dir.exists(), "nothing is created");

        let postgres = skilj::local::LocalPostgres::start(config.clone())
            .await
            .expect("the embedded Postgres starts");
        let url = skilj::local::running_database_url(&config)
            .unwrap()
            .expect("the running server is found");
        let pool = skilj_core::db::connect_read_only(
            &url,
            skilj_core::db::PgPoolOptions::new().max_connections(1),
            None,
        )
        .await
        .expect("its URL connects");
        let read_only: String = sqlx::query_scalar("SHOW default_transaction_read_only")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(read_only, "on");
        pool.close().await;
        postgres.shutdown().await.expect("it stops");
        assert_eq!(skilj::local::running_database_url(&config).unwrap(), None);
    });
}

/// `mcp --local` with no local-mode server running refuses with a message
/// saying how to start one, and exits 2 (docs/architecture.md §262).
#[cfg(feature = "mcp")]
#[test]
fn mcp_local_refuses_when_no_server_runs() {
    let scratch = Scratch::new();
    runtime().block_on(async {
        let data_dir = scratch.data_dir("mcp");
        let vars: std::collections::HashMap<&str, String> =
            [("SKILJ_LOCAL_DATA_DIR", data_dir.display().to_string())].into();
        let (client, server) = tokio::io::duplex(1024);
        let (server_read, server_write) = tokio::io::split(server);
        drop(client);
        let mut err = Vec::new();
        let status = skilj::mcp::run_with(
            ["--local".to_string()],
            |name| vars.get(name).map(std::ffi::OsString::from),
            &["wallet"],
            no_types,
            no_configuration,
            tokio::io::BufReader::new(server_read),
            server_write,
            &mut err,
        )
        .await;
        let err = String::from_utf8(err).unwrap();
        assert_eq!(status, 2, "{err}");
        assert!(err.contains("isn't running"), "{err}");
        assert!(err.contains("cargo run"), "{err}");
        assert!(!data_dir.exists(), "nothing is created");
    });
}
