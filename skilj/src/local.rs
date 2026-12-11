//! issue #100 - a supported single-user local mode.
//!
//! `postgresql_embedded` (already used by the test harnesses) starts a
//! real Postgres server (19 for a new data directory, below) in a data
//! directory of this process's own, creates one database, and hands back
//! its URL. Nothing here is a different storage engine or an in-memory
//! shortcut: it is the same Postgres schema, migrations and behaviour as a
//! production deployment, with the server owned by this process.
//!
//! The data directory persists between runs by default (`cleanup: false`);
//! `cleanup: true` deletes it when
//! [`LocalPostgres::shutdown`](crate::local::LocalPostgres::shutdown) runs
//! (or when the embedded server's handle is dropped, if the data
//! directory's turn, below, is free at that moment). The server listens on
//! `127.0.0.1` only (`listen_addresses`), never on a network interface.
//!
//! **A start never stops a server it didn't start** (docs/architecture.md
//! §259). A start that fails because a server already runs on the data
//! directory - another process's, or one a killed process left behind -
//! fails with [`Error::InUse`](crate::local::Error::InUse), whose message
//! gives the command that stops it, and leaves it running. A start that
//! fails before its server runs removes the data directory, with `cleanup`,
//! only when that start created and initialized it itself; once its server
//! runs, a failure creating the database stops that server - and, with
//! `cleanup`, the embedded backend then removes the data directory as
//! [`LocalPostgres::shutdown`](crate::local::LocalPostgres::shutdown) does,
//! while the system backend (as root) keeps its files.
//! Starts on one data directory take turns (`start_existing` too), and so
//! does a `cleanup` shutdown: each holds an exclusive lock on
//! [`lock_file`](crate::local::lock_file) - a start from before it looks at
//! the directory until it has started or cleaned up, a `cleanup` shutdown
//! from before it stops the server until it has removed the files - so
//! none acts on a cluster another is still making or removing. The lock
//! file is never removed: one file, which every start and `cleanup`
//! shutdown on the data directory locks.
//!
//! **The password is a real secret.** The login is the cluster's
//! superuser, and anyone who can log in as a Postgres superuser can run
//! programs as the user the server runs as (`COPY ... TO PROGRAM`) and read
//! every private field in plaintext. Listening on `127.0.0.1` keeps other
//! machines out, not other processes or users on this one. So the password
//! is generated randomly (256 bits) on first start and kept in
//! `<data_dir>.pgpass`, readable by the owner only (`0600` on Unix), and
//! read back on every later start so the same data directory keeps working.
//!
//! **The Postgres version is pinned, per major** (docs/architecture.md
//! §266). A data directory can only be opened by the major version that
//! created it; left unpinned, `postgresql_embedded` installs the newest
//! release it finds, so a new machine or a cleared install cache could
//! fetch a newer major and fail to start on existing data. So the embedded
//! backend reads the data directory's `PG_VERSION` and runs one exact
//! release of that major: 19.0.0 ([`postgres_version`](crate::local::postgres_version))
//! for a new data directory and for one 19 created, 18.6.0 for one an
//! earlier release created on 18 (an upstream bug in 18.6.1,
//! docs/architecture.md §224). Any other major is refused with
//! [`Error::UnsupportedPostgresMajor`](crate::local::Error::UnsupportedPostgresMajor).
//! Moving a data directory to a newer major is a deliberate
//! dump-and-restore (docs/postgres-compatibility.md), never something a
//! start or a dependency update does. As root, local mode runs the
//! system's Postgres instead, by the same rule: an existing data directory
//! on the installed major that created it, a new one on the newest
//! installed - the system, not skilj, decides which releases those are.
//!
//! Enabled by the `local` feature, so a consuming application that
//! already brings its own Postgres pays nothing for it.

use postgresql_embedded::{PostgreSQL, Settings, VersionReq};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// `postgresql_embedded` always initializes the `postgres` role
/// (`BOOTSTRAP_SUPERUSER`).
const LOCAL_USER: &str = "postgres";
const DEFAULT_DATABASE: &str = "skilj";

/// The Postgres version the embedded backend installs and runs for a new
/// data directory, and for one created on 19: exactly 19.0.0. A data
/// directory created on 18 keeps running on 18.6.0 instead; see this
/// module's own docs. As root, local mode runs the system's Postgres and
/// this pin does not apply.
pub fn postgres_version() -> VersionReq {
    VersionReq::parse("=19.0.0").expect("a valid version requirement")
}

/// The exact release the embedded backend runs a data directory of
/// `major` on, `None` for a major local mode does not open.
///
/// 18 is exactly 18.6.0 rather than any 18.x because of an upstream bug
/// (theseus-rs/postgresql-embedded#263): the 18.6.1 builds bundle their
/// own timezone data, with `UTC` and `Etc/UTC` as tar hardlinks that
/// `postgresql_archive`'s extractor skips, so every connection asking for
/// `TimeZone=UTC` - sqlx's, and `postgresql_embedded`'s own - is refused.
/// 18.6.0 uses the system's `/usr/share/zoneinfo` instead.
fn pinned_version(major: u32) -> Option<VersionReq> {
    match major {
        18 => Some(VersionReq::parse("=18.6.0").expect("a valid version requirement")),
        19 => Some(postgres_version()),
        _ => None,
    }
}

/// The release the embedded backend runs `data_dir` on: its `PG_VERSION`'s
/// major's pin ([`pinned_version`]), or [`postgres_version`] when it has no
/// `PG_VERSION` yet - the cluster `initdb` is about to create. Read in the
/// data directory's turn, so it matches the cluster the start opens.
fn version_for(data_dir: &Path) -> Result<VersionReq, Error> {
    let path = data_dir.join("PG_VERSION");
    let found = match std::fs::read_to_string(&path) {
        Ok(found) => found,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(postgres_version()),
        Err(source) => return Err(Error::Io { path, source }),
    };
    let found = found.trim();
    found
        .parse::<u32>()
        .ok()
        .and_then(pinned_version)
        .ok_or_else(|| Error::UnsupportedPostgresMajor {
            data_dir: data_dir.to_path_buf(),
            found: found.to_string(),
        })
}

/// Where and how [`LocalPostgres::start`] runs its server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalConfig {
    /// Where Postgres keeps its data. Created if missing.
    pub data_dir: PathBuf,
    /// `None`/`Some(0)` asks Postgres for an ephemeral port.
    pub port: Option<u16>,
    /// The database skilj uses, created if missing.
    pub database: String,
    /// Delete `data_dir` on shutdown.
    pub cleanup: bool,
}

impl Default for LocalConfig {
    fn default() -> Self {
        Self {
            data_dir: default_data_dir(),
            port: None,
            database: DEFAULT_DATABASE.to_string(),
            cleanup: false,
        }
    }
}

impl LocalConfig {
    /// `SKILJ_LOCAL_DATA_DIR`, `SKILJ_LOCAL_PORT`, `SKILJ_LOCAL_DATABASE`
    /// and `SKILJ_LOCAL_CLEANUP` (`true`/`1`), with the defaults above for
    /// anything unset. A malformed value is an error rather than silently
    /// ignored, so a typo never starts a server somewhere unexpected.
    pub fn from_env() -> Result<Self, Error> {
        Self::from_vars(|name| std::env::var_os(name))
    }

    /// [`from_env`](Self::from_env), with the variables read through `var`.
    pub(crate) fn from_vars(
        var: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Result<Self, Error> {
        let mut config = Self::default();
        if let Some(value) = var("SKILJ_LOCAL_DATA_DIR") {
            config.data_dir = PathBuf::from(value);
        }
        let var = |name: &str| var(name).map(|value| value.to_string_lossy().into_owned());
        if let Some(value) = var("SKILJ_LOCAL_PORT") {
            config.port = Some(value.parse().map_err(|_| Error::InvalidConfig {
                variable: "SKILJ_LOCAL_PORT".to_string(),
                value: value.to_string(),
            })?);
        }
        if let Some(value) = var("SKILJ_LOCAL_DATABASE") {
            config.database = value;
        }
        if let Some(value) = var("SKILJ_LOCAL_CLEANUP") {
            config.cleanup = match value.to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => true,
                "0" | "false" | "no" | "off" => false,
                _ => {
                    return Err(Error::InvalidConfig {
                        variable: "SKILJ_LOCAL_CLEANUP".to_string(),
                        value: value.to_string(),
                    })
                }
            };
        }
        config.validate()?;
        Ok(config)
    }

    /// Rejects a database name that cannot be safely placed in the URL
    /// and `CREATE DATABASE` statement. Called by [from_env](Self::from_env)
    /// and [start](LocalPostgres::start), so a hand-built config is
    /// checked too.
    pub fn validate(&self) -> Result<(), Error> {
        if self.database.is_empty()
            || !self
                .database
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            return Err(Error::InvalidDatabase {
                database: self.database.clone(),
            });
        }
        Ok(())
    }
}

/// The platform's per-user data directory, `skilj/postgresql` under it:
/// `%LOCALAPPDATA%`, else `$XDG_DATA_HOME`, else `~/.local/share`.
pub fn default_data_dir() -> PathBuf {
    if let Some(local_app_data) = std::env::var_os("LOCALAPPDATA") {
        return PathBuf::from(local_app_data)
            .join("skilj")
            .join("postgresql");
    }
    if let Some(xdg) = std::env::var_os("XDG_DATA_HOME") {
        return PathBuf::from(xdg).join("skilj").join("postgresql");
    }
    if let Some(home) = std::env::var_os("HOME") {
        return PathBuf::from(home)
            .join(".local")
            .join("share")
            .join("skilj")
            .join("postgresql");
    }
    PathBuf::from(".skilj").join("postgresql")
}

enum Backend {
    Embedded(Box<PostgreSQL>),
    /// System server binaries run as the `postgres` user, for when this
    /// process is root - which `initdb`/`postgres` refuse to run as.
    System {
        bin_dir: PathBuf,
    },
}

/// A running local Postgres. Keep it alive for as long as the `Skilj`
/// built against its URL is in use; call [shutdown](Self::shutdown) to
/// stop the server. Dropping it stops the embedded server too, but not
/// the system backend's (as root), which keeps running.
pub struct LocalPostgres {
    /// `None` once [`shutdown`](Self::shutdown) has taken it.
    server: Option<Backend>,
    database_url: String,
    display_url: String,
    data_dir: PathBuf,
    cleanup: bool,
    /// What this server's start created next to the data directory, which
    /// a `cleanup` removes with it: the system backend's socket directory
    /// and log, each only when its start created it itself, exclusively.
    /// The embedded backend makes nothing there; a path that was there
    /// already is never this server's to remove (CODEX-13, CODEX-14).
    made: Vec<Made>,
}

/// A path a start created next to the data directory, and how a `cleanup`
/// removes it.
enum Made {
    /// A directory, removed with what is in it.
    Dir(PathBuf),
    /// A file, removed only as a file: a directory found there instead is
    /// someone else's, and stays (CODEX-14).
    File(PathBuf),
}

impl Made {
    /// Removes it; one that is gone already is no error.
    fn remove(&self) -> Result<(), Error> {
        let (path, removed) = match self {
            Self::Dir(path) => (path, std::fs::remove_dir_all(path)),
            Self::File(path) => (path, remove_file_only(path)),
        };
        match removed {
            Err(source) if source.kind() != std::io::ErrorKind::NotFound => Err(Error::Io {
                path: path.clone(),
                source,
            }),
            _ => Ok(()),
        }
    }
}

/// Removes `path` only as a file - `remove_file` never recurses - and
/// leaves a directory found there, without an error (CODEX-14).
fn remove_file_only(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(_) if std::fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir()) => Ok(()),
        removed => removed,
    }
}

/// Creates the directory `path` (its parents as needed), answering whether
/// this call created it: `false` when a directory was there already, which
/// is then not this start's to remove. Exclusive, so a directory another
/// process makes at the same moment is never taken for this start's own
/// (CODEX-14).
fn create_dir_exclusive(path: &Path) -> Result<bool, Error> {
    let io_error = |source| Error::Io {
        path: path.to_path_buf(),
        source,
    };
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent).map_err(io_error)?;
    }
    match std::fs::create_dir(path) {
        Ok(()) => Ok(true),
        Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => {
            Ok(false)
        }
        Err(source) => Err(io_error(source)),
    }
}

/// Creates the file `path`, empty and owner-only, answering whether this
/// call created it: `false` when anything was there already. Exclusive,
/// like [`create_dir_exclusive`].
fn create_file_exclusive(path: &Path) -> Result<bool, Error> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    match options.open(path) {
        Ok(_) => Ok(true),
        Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(source) => Err(Error::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// `<data_dir>.keys.json`: where local mode keeps the encryption master
/// key, for a [`KeyFileProvider`](crate::KeyFileProvider) - next to the
/// data it protects, owner-only, created on first use
/// (docs/architecture.md §230):
///
/// ```no_run
/// # fn example(config: &skilj::local::LocalConfig) -> Result<(), skilj_core::encryption::Error> {
/// let keys = skilj::KeyFileProvider::open(skilj::local::key_file(&config.data_dir))?;
/// # let _ = keys; Ok(()) }
/// ```
///
/// Deleting the data directory without it is fine; deleting it without
/// the data directory makes every sensitive field in that data unreadable.
pub fn key_file(data_dir: &Path) -> PathBuf {
    data_dir.with_extension("keys.json")
}

/// `<data_dir>.lock`, `.lock` appended to the data directory's whole name:
/// what a start on `data_dir`, and a `cleanup` shutdown, hold an exclusive
/// lock on while they make, start or remove the cluster, so another waits
/// for them (docs/architecture.md §259). Never removed: a file removed
/// while another process waits on its lock would let a third lock a new
/// file at the same path at once.
pub fn lock_file(data_dir: &Path) -> PathBuf {
    // Appended, not `with_extension`: a data directory named `x.lock` would
    // be its own lock file. `components` drops a trailing separator, which
    // would put the file inside the directory.
    let mut name = data_dir.components().collect::<PathBuf>().into_os_string();
    name.push(".lock");
    PathBuf::from(name)
}

/// Opens `data_dir`'s [`lock_file`], creating it the first time.
fn open_lock_file(data_dir: &Path) -> Result<(PathBuf, std::fs::File), Error> {
    let path = lock_file(data_dir);
    let io_error = |source| Error::Io {
        path: path.clone(),
        source,
    };
    // Root opens it too; a symlink planted there would point it elsewhere.
    refuse_symlink(&path)?;
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent).map_err(io_error)?;
    }
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .map_err(io_error)?;
    Ok((path, file))
}

/// Waits for, and takes, the exclusive lock on `data_dir`'s
/// [`lock_file`]; released when the answered file is dropped. Tries the
/// lock again every [`TURN_POLL`] instead of blocking a thread on it, so
/// dropping the future ends the wait: a thread blocked on the lock would
/// keep the runtime from shutting down until the holder let go (CODE-16).
async fn take_turn(data_dir: &Path) -> Result<std::fs::File, Error> {
    let (path, file) = open_lock_file(data_dir)?;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(std::fs::TryLockError::WouldBlock) => tokio::time::sleep(TURN_POLL).await,
            Err(std::fs::TryLockError::Error(source)) => return Err(Error::Io { path, source }),
        }
    }
}

/// How often [`take_turn`] tries the lock again.
const TURN_POLL: Duration = Duration::from_millis(50);

/// [`take_turn`] without waiting: `None` when another holds the turn, or
/// the lock file can't be used.
fn try_take_turn(data_dir: &Path) -> Option<std::fs::File> {
    let (_, file) = open_lock_file(data_dir).ok()?;
    file.try_lock().ok()?;
    Some(file)
}

/// `<data_dir>.pgpass` - outside `data_dir`, because `initdb` refuses a
/// directory that already has anything in it.
pub fn password_file(data_dir: &Path) -> PathBuf {
    data_dir.with_extension("pgpass")
}

/// Reads the password from `path`, or, the first time, generates one and
/// writes it there owner-only. `postgresql_embedded` only writes its own
/// password file when none exists, so creating it here first is what
/// decides its permissions. An existing file readable by anyone else is
/// narrowed to owner-only rather than trusted as is.
pub fn load_or_create_password(path: &Path) -> Result<String, Error> {
    let io_error = |source| Error::Io {
        path: path.to_path_buf(),
        source,
    };
    if path.exists() {
        restrict_to_owner(path).map_err(io_error)?;
        let password = std::fs::read_to_string(path).map_err(io_error)?;
        let password = password.trim().to_string();
        if password.is_empty() {
            return Err(Error::EmptyPasswordFile {
                path: path.to_path_buf(),
            });
        }
        return Ok(password);
    }
    let password = skilj_core::shared::try_generate_token_secret()
        .map_err(|error| io_error(std::io::Error::other(error)))?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).map_err(io_error)?;
    file.write_all(password.as_bytes()).map_err(io_error)?;
    Ok(password)
}

#[cfg(unix)]
fn restrict_to_owner(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(path)?.permissions().mode();
    if mode & 0o077 != 0 {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

/// On Windows the file lives under the user's own profile directory, whose
/// default ACL already keeps other users out.
#[cfg(not(unix))]
fn restrict_to_owner(_path: &Path) -> std::io::Result<()> {
    Ok(())
}

impl LocalPostgres {
    /// Installs (first run only), initializes, starts, and creates the
    /// configured database if it does not exist yet. Fails with
    /// [`Error::InUse`] when a server already runs on the data directory,
    /// which it leaves alone.
    pub async fn start(config: LocalConfig) -> Result<Self, Error> {
        config.validate()?;
        // Held until this start has returned (docs/architecture.md §259).
        let _turn = take_turn(&config.data_dir).await?;
        if running_as_root() {
            return Self::start_system(config).await;
        }
        Self::start_embedded(config).await
    }

    async fn start_embedded(config: LocalConfig) -> Result<Self, Error> {
        let created_dir = create_dir_exclusive(&config.data_dir)?;
        // In this start's turn, so it is the cluster this start opens.
        let version = version_for(&config.data_dir)?;

        let password_file = password_file(&config.data_dir);
        let created_password = !password_file.exists();
        let password = load_or_create_password(&password_file)?;
        let running_before = running_postmaster(&config.data_dir);
        let initialized_before = config.data_dir.join("postgresql.conf").exists();

        let mut server = std::mem::ManuallyDrop::new(PostgreSQL::new(embedded_settings(
            &config,
            &password,
            password_file.clone(),
            version,
        )));
        // Until the server is up, nothing drops `server`: its `Drop` stops
        // whatever server runs on the data directory - another process's,
        // when that one is why this start failed - and with `cleanup` would
        // delete its data (docs/architecture.md §259). A failed or
        // cancelled start leaks the handle instead, which holds no
        // resource.
        let mut initdb_ran = false;
        let started: Result<(), Error> = async {
            server.setup().await?;
            initdb_ran = !initialized_before;
            // Every connection asks for `TimeZone=UTC` (sqlx's default, and
            // `postgresql_embedded`'s own), and the server refuses it with no
            // hint of why when it has no UTC zone file; say which file instead.
            if let Some((path, fix)) = missing_utc_zone(
                &server.settings().installation_dir,
                Path::new(SYSTEM_ZONEINFO),
            ) {
                return Err(Error::MissingTimezoneData { path, fix });
            }
            server.start().await?;
            Ok(())
        }
        .await;
        if let Err(err) = started {
            let stop = stop_command(
                &server.settings().installation_dir.join("bin"),
                &config.data_dir,
                false,
            );
            clean_up_failed_start(&config, created_dir && initdb_ran, created_password, &[]);
            return Err(in_use_or(err, running_before, stop));
        }
        let server = Box::new(std::mem::ManuallyDrop::into_inner(server));
        let finished: Result<String, Error> = async {
            if !server.database_exists(&config.database).await? {
                server.create_database(&config.database).await?;
            }
            Ok(server.settings().url(&config.database))
        }
        .await;
        let database_url = match finished {
            Ok(url) => url,
            Err(err) => {
                // Started by this attempt: stopped again by its drop, and
                // with `cleanup` deleted, as before - in this start's turn.
                drop(server);
                if config.cleanup {
                    let _ = remove_local_files(&config.data_dir, &[]);
                }
                return Err(err);
            }
        };
        let display_url = database_url.replace(&password, "***");
        Ok(Self {
            server: Some(Backend::Embedded(server)),
            database_url,
            display_url,
            data_dir: config.data_dir,
            cleanup: config.cleanup,
            made: Vec::new(),
        })
    }

    /// Starts the server on `config`'s existing data, creating nothing:
    /// no data directory, password file, cluster or database, and never
    /// cleaning up - what a read-only check such as the application's
    /// `doctor --local` needs (docs/architecture.md §259). `Ok(None)` when
    /// the data directory holds no cluster (no `PG_VERSION`), without
    /// touching the file system; [`Error::NoDatabase`], the started server
    /// stopped again, when the cluster lacks the database;
    /// [`Error::InUse`] when a server already runs on it. Takes its turn
    /// like a start ([`lock_file`], the one file it may create), so it
    /// never starts a cluster another start is making or a `cleanup`
    /// shutdown is removing. Stop the server with
    /// [`shutdown`](Self::shutdown).
    pub async fn start_existing(config: LocalConfig) -> Result<Option<Self>, Error> {
        config.validate()?;
        if !config.data_dir.join("PG_VERSION").exists() {
            return Ok(None);
        }
        // Held until this start has returned (docs/architecture.md §259).
        let _turn = take_turn(&config.data_dir).await?;
        // Removed while it waited, by a `cleanup` shutdown.
        if !config.data_dir.join("PG_VERSION").exists() {
            return Ok(None);
        }
        let running_before = running_postmaster(&config.data_dir);
        let password = read_password(&password_file(&config.data_dir))?;
        if running_as_root() {
            return Self::start_existing_system(config, password, running_before)
                .await
                .map(Some);
        }
        // Only now, past both `PG_VERSION` checks: a directory without one
        // is `Ok(None)` above, never a new 19 cluster.
        let version = version_for(&config.data_dir)?;
        let mut server = std::mem::ManuallyDrop::new(PostgreSQL::new(embedded_settings(
            &config,
            &password,
            password_file(&config.data_dir),
            version,
        )));
        let started: Result<(), Error> = async {
            server.setup().await?;
            if let Some((path, fix)) = missing_utc_zone(
                &server.settings().installation_dir,
                Path::new(SYSTEM_ZONEINFO),
            ) {
                return Err(Error::MissingTimezoneData { path, fix });
            }
            server.start().await?;
            Ok(())
        }
        .await;
        if let Err(err) = started {
            let stop = stop_command(
                &server.settings().installation_dir.join("bin"),
                &config.data_dir,
                false,
            );
            return Err(in_use_or(err, running_before, stop));
        }
        let server = Box::new(std::mem::ManuallyDrop::into_inner(server));
        match server.database_exists(&config.database).await {
            Ok(true) => {}
            Ok(false) => {
                drop(server);
                return Err(Error::NoDatabase {
                    database: config.database,
                });
            }
            Err(err) => {
                drop(server);
                return Err(err.into());
            }
        }
        let database_url = server.settings().url(&config.database);
        let display_url = database_url.replace(&password, "***");
        Ok(Some(Self {
            server: Some(Backend::Embedded(server)),
            database_url,
            display_url,
            data_dir: config.data_dir,
            cleanup: false,
            made: Vec::new(),
        }))
    }

    /// [`start_existing`](Self::start_existing) as root: the system's
    /// server binaries, as the `postgres` user.
    async fn start_existing_system(
        config: LocalConfig,
        password: String,
        running_before: bool,
    ) -> Result<Self, Error> {
        let existing_major = std::fs::read_to_string(config.data_dir.join("PG_VERSION"))
            .ok()
            .and_then(|version| version.trim().parse::<u32>().ok());
        let bin_dir = system_pg_bin(existing_major).ok_or(Error::NoSystemPostgres)?;
        let socket_dir = config.data_dir.with_extension("sockets");
        refuse_symlink(&config.data_dir)?;
        refuse_symlink(&socket_dir)?;
        refuse_trust_authentication(&config.data_dir)?;
        if !socket_dir.exists() {
            std::fs::create_dir_all(&socket_dir).map_err(|source| Error::Io {
                path: socket_dir.clone(),
                source,
            })?;
            set_owner_only_dir(&socket_dir)?;
            chown_to_postgres(&socket_dir).await?;
        }
        let port = start_system_server(&config, &bin_dir, &socket_dir)
            .await
            .map_err(|err| {
                in_use_or(
                    err,
                    running_before,
                    stop_command(&bin_dir, &config.data_dir, true),
                )
            })?;
        let exists = match system_database_exists(&config, &bin_dir, &socket_dir, port).await {
            Ok(exists) => exists,
            Err(err) => {
                stop_system_server(&bin_dir, &config.data_dir).await;
                return Err(err);
            }
        };
        if !exists {
            stop_system_server(&bin_dir, &config.data_dir).await;
            return Err(Error::NoDatabase {
                database: config.database,
            });
        }
        let database_url = format!(
            "postgres://{LOCAL_USER}:{password}@127.0.0.1:{port}/{}",
            config.database
        );
        let display_url = database_url.replace(&password, "***");
        Ok(Self {
            server: Some(Backend::System { bin_dir }),
            database_url,
            display_url,
            data_dir: config.data_dir,
            cleanup: false,
            made: Vec::new(),
        })
    }

    /// Root fallback: `initdb` and `postgres` refuse to run as root, so
    /// the system's server binaries are run as the `postgres` user via
    /// `runuser` - the same arrangement as `scripts/ci-postgres-local.sh`
    /// and `skilj_test_support::FailoverServer`.
    ///
    /// Same login rules as the embedded path: TCP on `127.0.0.1` needs the
    /// random password from `<data_dir>.pgpass` (`scram-sha-256`), set by
    /// `initdb` itself. This process's own setup commands use a Unix socket
    /// in `<data_dir>.sockets`, owner-only, with `peer` authentication - so
    /// only the operating-system user `postgres` gets in that way. Never
    /// `trust`: on a shared machine that would let any local process in as
    /// superuser with no password at all.
    async fn start_system(config: LocalConfig) -> Result<Self, Error> {
        let existing_major = std::fs::read_to_string(config.data_dir.join("PG_VERSION"))
            .ok()
            .and_then(|version| version.trim().parse::<u32>().ok());
        let bin_dir = system_pg_bin(existing_major).ok_or(Error::NoSystemPostgres)?;
        // Outside `data_dir`: `initdb` refuses a directory that already has
        // anything in it.
        let socket_dir = config.data_dir.with_extension("sockets");
        // Root hands these to `postgres`; a symlink planted at either path
        // (a data directory in a shared, writable place) would hand over
        // whatever it points at instead.
        refuse_symlink(&config.data_dir)?;
        refuse_symlink(&socket_dir)?;
        let running_before = running_postmaster(&config.data_dir);
        let created_dir = create_dir_exclusive(&config.data_dir)?;
        chown_to_postgres(&config.data_dir).await?;
        // The socket directory and `pg_ctl`'s log are this start's to
        // remove with `cleanup` only when it created them itself,
        // exclusively, so nothing that was there before it, or that
        // another process put there meanwhile, is (CODEX-13, CODEX-14).
        let mut made = Vec::new();
        if create_dir_exclusive(&socket_dir)? {
            made.push(Made::Dir(socket_dir.clone()));
        }
        set_owner_only_dir(&socket_dir)?;
        chown_to_postgres(&socket_dir).await?;

        let created_password = !password_file(&config.data_dir).exists();
        let password = load_or_create_password(&password_file(&config.data_dir))?;
        if existing_major.is_none() {
            // `initdb` reads the superuser password from a file it can open
            // as `postgres`; the `.pgpass` file stays root-only, so this is a
            // short-lived owner-only copy, removed straight after.
            let pwfile = config.data_dir.with_extension("initpw");
            let _ = std::fs::remove_file(&pwfile);
            {
                let mut options = std::fs::OpenOptions::new();
                options.write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                let io_error = |source| Error::Io {
                    path: pwfile.clone(),
                    source,
                };
                let mut file = options.open(&pwfile).map_err(io_error)?;
                file.write_all(password.as_bytes()).map_err(io_error)?;
            }
            let initialized = async {
                chown_to_postgres(&pwfile).await?;
                let mut initdb = as_postgres(&bin_dir, "initdb");
                initdb
                    .args([
                        "--auth-host=scram-sha-256",
                        "--auth-local=peer",
                        "-U",
                        LOCAL_USER,
                    ])
                    .arg(format!("--pwfile={}", pwfile.display()))
                    .arg("-D")
                    .arg(&config.data_dir);
                run_as_postgres_output(&mut initdb).await
            }
            .await;
            let _ = std::fs::remove_file(&pwfile);
            initialized?;
        } else {
            refuse_trust_authentication(&config.data_dir)?;
        }
        // Created here for `pg_ctl` to write to, as `postgres`, so that
        // whether it is this start's is known (CODEX-14).
        let log = config.data_dir.with_extension("log");
        if create_file_exclusive(&log)? {
            made.push(Made::File(log.clone()));
            chown_to_postgres(&log).await?;
        }

        let port = match start_system_server(&config, &bin_dir, &socket_dir).await {
            Ok(port) => port,
            Err(err) => {
                clean_up_failed_start(
                    &config,
                    created_dir && existing_major.is_none(),
                    created_password,
                    &made,
                );
                return Err(in_use_or(
                    err,
                    running_before,
                    stop_command(&bin_dir, &config.data_dir, true),
                ));
            }
        };
        // Started by this attempt: whatever fails from here stops it again.
        let created: Result<(), Error> = async {
            if !system_database_exists(&config, &bin_dir, &socket_dir, port).await? {
                let socket = socket_dir.display().to_string();
                let port_arg = port.to_string();
                let mut createdb = as_postgres(&bin_dir, "createdb");
                createdb
                    .args(["-h", &socket, "-p", &port_arg, "-U", LOCAL_USER])
                    .arg(&config.database);
                run_as_postgres_output(&mut createdb).await?;
            }
            Ok(())
        }
        .await;
        if let Err(err) = created {
            stop_system_server(&bin_dir, &config.data_dir).await;
            return Err(err);
        }
        let database_url = format!(
            "postgres://{LOCAL_USER}:{password}@127.0.0.1:{port}/{}",
            config.database
        );
        let display_url = database_url.replace(&password, "***");
        Ok(Self {
            server: Some(Backend::System { bin_dir }),
            database_url,
            display_url,
            data_dir: config.data_dir,
            cleanup: config.cleanup,
            made,
        })
    }

    /// The connection URL, **including the superuser password** - pass it
    /// to `Skilj`, never print or log it; use [display_url](Self::display_url)
    /// for that.
    pub fn database_url(&self) -> &str {
        &self.database_url
    }

    /// [database_url](Self::database_url) with the password replaced by
    /// `***`, safe to print.
    pub fn display_url(&self) -> &str {
        &self.display_url
    }

    /// Where this server keeps its data.
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Stops the server, and removes the data directory and its password
    /// file when `cleanup` was requested - and, on the system backend (as
    /// root), `<data_dir>.sockets` and `<data_dir>.log`, each only when
    /// this server's start created it. A `cleanup` shutdown takes the data
    /// directory's turn ([`lock_file`]) before it stops the server and
    /// holds it until the files are removed, so no start acts on the
    /// cluster in between (docs/architecture.md §259); when the turn can't
    /// be taken, the server is stopped all the same and its files kept.
    pub async fn shutdown(mut self) -> Result<(), Error> {
        let Some(server) = self.server.take() else {
            return Ok(());
        };
        let turn = if self.cleanup {
            Some(take_turn(&self.data_dir).await)
        } else {
            None
        };
        match &server {
            Backend::Embedded(server) => {
                server.stop().await?;
            }
            Backend::System { bin_dir, .. } => {
                let mut stop = as_postgres(bin_dir, "pg_ctl");
                // `fast`, not `immediate`: a clean shutdown, so the next
                // start needs no crash recovery.
                stop.args(["stop", "-m", "fast", "-w", "-D"])
                    .arg(&self.data_dir);
                run_as_postgres_output(&mut stop).await?;
            }
        }
        drop(server);
        if let Some(turn) = turn {
            let _turn = turn?;
            remove_local_files(&self.data_dir, &self.made)?;
        }
        Ok(())
    }
}

impl Drop for LocalPostgres {
    /// Dropped without [`shutdown`](Self::shutdown): the embedded server is
    /// stopped (`postgresql_embedded`'s own `Drop`), and with `cleanup` the
    /// data directory and its password file removed - only when the data
    /// directory's turn is free at once.
    /// A drop can't wait for it, and removing without it could delete a
    /// cluster another start is making; so then the files stay. The system
    /// backend's server keeps running, as before.
    fn drop(&mut self) {
        let Some(Backend::Embedded(server)) = self.server.take() else {
            return;
        };
        let turn = if self.cleanup {
            try_take_turn(&self.data_dir)
        } else {
            None
        };
        drop(server);
        if !self.cleanup {
            return;
        }
        match turn {
            Some(_turn) => {
                let _ = remove_local_files(&self.data_dir, &self.made);
            }
            None => tracing::warn!(
                data_dir = %self.data_dir.display(),
                "local Postgres dropped while another start or shutdown held its data directory's \
                 turn: its files are kept"
            ),
        }
    }
}

/// Removes the data directory, its password file, which must not outlive
/// the data, and `made`, what the server's start created next to it
/// ([`LocalPostgres`]'s `made`) - nothing else that happens to sit there
/// (CODEX-13), and never the [`lock_file`]. Only the data directory and a
/// directory in `made` are removed recursively; the password file and the
/// log only as files (CODEX-14). Each of `made` is tried even when one
/// before it fails; the first failure is answered. Call it only holding
/// the data directory's turn.
fn remove_local_files(data_dir: &Path, made: &[Made]) -> Result<(), Error> {
    Made::Dir(data_dir.to_path_buf()).remove()?;
    Made::File(password_file(data_dir)).remove()?;
    let mut failed = None;
    for made in made {
        if let Err(err) = made.remove() {
            failed.get_or_insert(err);
        }
    }
    failed.map_or(Ok(()), Err)
}

/// The `postgresql_embedded` settings for `config`'s server, on `version`
/// ([`version_for`]).
fn embedded_settings(
    config: &LocalConfig,
    password: &str,
    password_file: PathBuf,
    version: VersionReq,
) -> Settings {
    let mut settings = Settings::new();
    settings.version = version;
    settings.data_dir = config.data_dir.clone();
    settings.password_file = password_file;
    settings.host = "127.0.0.1".to_string();
    // `host` only shapes the URL; this is what the server binds to.
    settings
        .configuration
        .insert("listen_addresses".to_string(), "127.0.0.1".to_string());
    // `postgresql_embedded` starts the server with `-F` (fsync off),
    // fine for a test fixture and not for a data directory that is
    // kept: an OS crash could lose committed data or corrupt the
    // cluster. `-c` options come after `-F`, so this one wins
    // (docs/architecture.md §226).
    settings
        .configuration
        .insert("fsync".to_string(), "on".to_string());
    settings.port = config.port.unwrap_or(0);
    settings.username = LOCAL_USER.to_string();
    settings.password = password.to_string();
    // `temporary` is `postgresql_embedded`'s own cleanup switch, which
    // removes the files in its `Drop` without the data directory's turn;
    // `cleanup` is this module's own instead (docs/architecture.md §259).
    settings.temporary = false;
    settings.timeout = Some(Duration::from_secs(60));
    settings
}

/// Whether a server runs on `data_dir`: its `postmaster.pid` names a
/// process that is alive. A pid file a crash left behind, whose process is
/// gone, Postgres removes itself on the next start (docs/architecture.md
/// §259). Where processes can't be looked up, an existing pid file counts.
fn running_postmaster(data_dir: &Path) -> bool {
    let Ok(contents) = std::fs::read_to_string(data_dir.join("postmaster.pid")) else {
        return false;
    };
    let Some(pid) = contents
        .lines()
        .next()
        .and_then(|line| line.trim().parse::<u32>().ok())
    else {
        return true;
    };
    let proc = Path::new("/proc");
    if proc.is_dir() {
        proc.join(pid.to_string()).exists()
    } else {
        true
    }
}

/// The URL of the server local mode already runs on `config.data_dir`, for
/// the MCP server's `--local` (docs/architecture.md §262): the port from
/// its `postmaster.pid` (line 4), once that says `ready` (line 8), the
/// password from [`password_file`], which must exist. `None` when no
/// server runs there, or one is still starting or stopping. Starts, stops
/// and creates nothing. The URL holds the superuser password: pass it on,
/// never print it.
pub fn running_database_url(config: &LocalConfig) -> Result<Option<String>, Error> {
    config.validate()?;
    if !running_postmaster(&config.data_dir) {
        return Ok(None);
    }
    let Ok(contents) = std::fs::read_to_string(config.data_dir.join("postmaster.pid")) else {
        return Ok(None);
    };
    let lines: Vec<&str> = contents.lines().map(str::trim).collect();
    let port = lines.get(3).and_then(|line| line.parse::<u16>().ok());
    let (Some(port), Some(&"ready")) = (port, lines.get(7)) else {
        return Ok(None);
    };
    let password = read_password(&password_file(&config.data_dir))?;
    let password: String = password
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(byte).to_string()
            }
            other => format!("%{other:02X}"),
        })
        .collect();
    Ok(Some(format!(
        "postgres://{LOCAL_USER}:{password}@127.0.0.1:{port}/{}",
        config.database
    )))
}

/// The password in `path`, which must exist: nothing is created.
fn read_password(path: &Path) -> Result<String, Error> {
    let password = std::fs::read_to_string(path).map_err(|source| Error::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let password = password.trim().to_string();
    if password.is_empty() {
        return Err(Error::EmptyPasswordFile {
            path: path.to_path_buf(),
        });
    }
    Ok(password)
}

/// The command that stops the server running on `data_dir`.
fn stop_command(bin_dir: &Path, data_dir: &Path, as_postgres_user: bool) -> String {
    let command = format!(
        "{} stop -D {}",
        bin_dir.join("pg_ctl").display(),
        data_dir.display()
    );
    if as_postgres_user {
        format!("runuser -u postgres -- {command}")
    } else {
        command
    }
}

/// A start that failed while a server already ran on the data directory
/// is [`Error::InUse`], with the cause and the command that stops it.
fn in_use_or(err: Error, running_before: bool, stop_command: String) -> Error {
    if running_before {
        Error::InUse {
            stop_command,
            source: Box::new(err),
        }
    } else {
        err
    }
}

/// After a failed start with `cleanup`, removes what
/// [`LocalPostgres::shutdown`] would have - but only what this attempt made:
/// a data directory it created and initialized itself (`initialized`), and
/// never while a server runs on it (docs/architecture.md §259), its password
/// file when it created that, and `made`, what it created next to it
/// ([`LocalPostgres`]'s `made`; CODEX-13). A failed `initdb` removes what it
/// wrote itself. The [`lock_file`] stays: another start may be waiting on
/// it.
fn clean_up_failed_start(
    config: &LocalConfig,
    initialized: bool,
    created_password: bool,
    made: &[Made],
) {
    if !config.cleanup || !initialized || config.data_dir.join("postmaster.pid").exists() {
        return;
    }
    let _ = std::fs::remove_dir_all(&config.data_dir);
    if created_password {
        let _ = std::fs::remove_file(password_file(&config.data_dir));
    }
    for made in made {
        let _ = made.remove();
    }
}

/// `pg_ctl start` on `config`'s data directory as the `postgres` user;
/// answers the port.
async fn start_system_server(
    config: &LocalConfig,
    bin_dir: &Path,
    socket_dir: &Path,
) -> Result<u16, Error> {
    let port = match config.port {
        Some(port) if port != 0 => port,
        _ => free_port()?,
    };
    // No `-F`: the data directory is kept, so fsync stays on
    // (docs/architecture.md §226).
    let options = format!(
        "-p {port} -k {} -c listen_addresses=127.0.0.1",
        socket_dir.display()
    );
    let log = config.data_dir.with_extension("log");
    let mut start = as_postgres(bin_dir, "pg_ctl");
    start
        .args(["start", "-w", "-t", "60", "-D"])
        .arg(&config.data_dir)
        .arg("-l")
        .arg(&log)
        .arg("-o")
        .arg(&options);
    run_as_postgres_output(&mut start).await?;
    Ok(port)
}

/// Whether `config`'s database exists on the system server at `port`.
async fn system_database_exists(
    config: &LocalConfig,
    bin_dir: &Path,
    socket_dir: &Path,
    port: u16,
) -> Result<bool, Error> {
    let socket = socket_dir.display().to_string();
    let port_arg = port.to_string();
    // `config.validate` already restricts the name to ASCII letters,
    // digits, `_` and `-`, so interpolating it is safe.
    let check = format!(
        "SELECT 1 FROM pg_database WHERE datname='{}'",
        config.database
    );
    let mut query = as_postgres(bin_dir, "psql");
    query.args([
        "-h", &socket, "-p", &port_arg, "-U", LOCAL_USER, "-d", "postgres", "-tAc", &check,
    ]);
    let exists = run_as_postgres_output(&mut query).await?;
    Ok(String::from_utf8_lossy(&exists.stdout).trim() == "1")
}

/// Stops the system server this process started on `data_dir`, after a
/// later step of its start failed. Its own failure is logged: the step's
/// error is what the caller reports.
async fn stop_system_server(bin_dir: &Path, data_dir: &Path) {
    let mut stop = as_postgres(bin_dir, "pg_ctl");
    stop.args(["stop", "-m", "fast", "-w", "-D"]).arg(data_dir);
    if let Err(err) = run_as_postgres_output(&mut stop).await {
        tracing::warn!(error = %err, data_dir = %data_dir.display(), "could not stop the local Postgres again");
    }
}

/// `program` from `bin_dir` run as the `postgres` user.
fn as_postgres(bin_dir: &Path, program: &str) -> tokio::process::Command {
    let mut command = tokio::process::Command::new("runuser");
    command
        .args(["-u", "postgres", "--"])
        .arg(bin_dir.join(program));
    command
}

async fn run_as_postgres_output(
    command: &mut tokio::process::Command,
) -> Result<std::process::Output, Error> {
    let output = command.output().await.map_err(|source| Error::Io {
        path: PathBuf::from("runuser -u postgres"),
        source,
    })?;
    if output.status.success() {
        Ok(output)
    } else {
        Err(Error::Command {
            command: "runuser -u postgres".to_string(),
            stdout: String::from_utf8_lossy(&output.stdout).to_string(),
            stderr: String::from_utf8_lossy(&output.stderr).to_string(),
        })
    }
}

fn free_port() -> Result<u16, Error> {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map(|address| address.port())
        .map_err(Error::IoSocket)
}

async fn chown_to_postgres(path: &Path) -> Result<(), Error> {
    run_as_postgres_output(
        // `-h`: change a symlink itself, never what it points at.
        tokio::process::Command::new("chown")
            .arg("-h")
            .arg("postgres:postgres")
            .arg(path),
    )
    .await
    .map(|_| ())
}

fn refuse_symlink(path: &Path) -> Result<(), Error> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(Error::SymbolicLink {
            path: path.to_path_buf(),
        }),
        _ => Ok(()),
    }
}

#[cfg(unix)]
fn set_owner_only_dir(path: &Path) -> Result<(), Error> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).map_err(|source| {
        Error::Io {
            path: path.to_path_buf(),
            source,
        }
    })
}

#[cfg(not(unix))]
fn set_owner_only_dir(_path: &Path) -> Result<(), Error> {
    Ok(())
}

/// A data directory an earlier development build initialized with `trust`
/// authentication lets any local process in as superuser. Refused rather
/// than silently kept; it has no password to migrate to.
fn refuse_trust_authentication(data_dir: &Path) -> Result<(), Error> {
    let hba = data_dir.join("pg_hba.conf");
    let Ok(contents) = std::fs::read_to_string(&hba) else {
        return Ok(());
    };
    let trusts = contents.lines().any(|line| {
        let line = line.split('#').next().unwrap_or("");
        line.split_whitespace().any(|word| word == "trust")
    });
    if trusts {
        return Err(Error::TrustAuthentication { path: hba });
    }
    Ok(())
}

/// Where a Postgres built `--with-system-tzdata` reads its time zones -
/// what 18.6.0, the release an 18 data directory runs on
/// ([`pinned_version`]), is built with. 19.0.0 bundles its own
/// `share/timezone` instead, which [`missing_utc_zone`] checks.
const SYSTEM_ZONEINFO: &str = "/usr/share/zoneinfo";

/// The UTC zone file the installed server would read, and how to provide
/// it, when that file is missing. A build with its own `share/timezone`
/// reads only that one, whatever the system has; any other build reads the
/// system's tzdata.
fn missing_utc_zone(installation_dir: &Path, system_zoneinfo: &Path) -> Option<(PathBuf, String)> {
    let bundled = installation_dir.join("share").join("timezone");
    if bundled.is_dir() {
        let utc = bundled.join("UTC");
        return (!utc.exists()).then(|| {
            let fix = format!(
                "this Postgres install lacks its own UTC time zone \
                 (theseus-rs/postgresql-embedded#263); delete {} to reinstall it",
                installation_dir.display()
            );
            (utc, fix)
        });
    }
    let utc = system_zoneinfo.join("UTC");
    (!utc.exists()).then(|| {
        let fix = "install the system's time zone data, the `tzdata` package".to_string();
        (utc, fix)
    })
}

/// Whether this process runs as root, which Postgres refuses to.
fn running_as_root() -> bool {
    std::process::Command::new("id")
        .arg("-u")
        .output()
        .is_ok_and(|output| String::from_utf8_lossy(&output.stdout).trim() == "0")
}

/// The system's Postgres server binaries: `SKILJ_LOCAL_PGBIN` (or
/// `SKILJ_TEST_PGBIN`, its name before 0.1.1, still read); else, for an
/// existing data directory, the `/usr/lib/postgresql/<major>/bin` that
/// matches its `PG_VERSION` (a data directory only opens under the major
/// version that created it); else the newest one there (Debian's layout);
/// else wherever `pg_ctl` is on the `PATH`. The same keep-its-major rule
/// as the embedded backend's [`version_for`], with the system, not skilj,
/// deciding which release of each major is installed.
fn system_pg_bin(existing_major: Option<u32>) -> Option<PathBuf> {
    if let Ok(dir) =
        std::env::var("SKILJ_LOCAL_PGBIN").or_else(|_| std::env::var("SKILJ_TEST_PGBIN"))
    {
        return Some(dir.into());
    }
    if let Some(major) = existing_major {
        let bin = PathBuf::from(format!("/usr/lib/postgresql/{major}/bin"));
        if bin.join("pg_ctl").exists() {
            return Some(bin);
        }
    }
    let newest = std::fs::read_dir("/usr/lib/postgresql")
        .ok()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let version: u32 = entry.file_name().to_string_lossy().parse().ok()?;
            let bin = entry.path().join("bin");
            bin.join("pg_ctl").exists().then_some((version, bin))
        })
        .max_by_key(|(version, _)| *version)
        .map(|(_, bin)| bin);
    newest.or_else(|| {
        let output = std::process::Command::new("sh")
            .args(["-c", "command -v pg_ctl"])
            .output()
            .ok()?;
        let path = String::from_utf8_lossy(&output.stdout).trim().to_string();
        std::path::Path::new(&path)
            .parent()
            .map(|dir| dir.to_path_buf())
    })
}

/// Why local mode could not start or stop its server.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The embedded server failed to install, start or stop.
    #[error("local Postgres: {0}")]
    Embedded(#[from] postgresql_embedded::Error),

    /// A system Postgres command (root mode) exited unsuccessfully.
    #[error("local Postgres: {command} failed: stdout={stdout} stderr={stderr}")]
    Command {
        /// The program that failed.
        command: String,
        /// Its standard output.
        stdout: String,
        /// Its standard error.
        stderr: String,
    },

    /// No free local port could be found.
    #[error("local Postgres: cannot bind a socket: {0}")]
    IoSocket(#[source] std::io::Error),

    /// A file or directory local mode manages could not be used.
    #[error("local Postgres: {path}: {source}")]
    Io {
        /// The file or directory.
        path: PathBuf,
        /// What went wrong.
        #[source]
        source: std::io::Error,
    },

    /// An environment variable (or the system binaries it names) is not
    /// usable.
    #[error("local Postgres: {variable}={value:?} is not valid")]
    InvalidConfig {
        /// The variable's name.
        variable: String,
        /// Its value, or why nothing usable was found.
        value: String,
    },

    /// Running as root, local mode runs the system's Postgres server
    /// binaries as the `postgres` user, and none were found.
    #[error(
        "local Postgres: running as root, which needs the system's PostgreSQL server \
         binaries, and none were found; install `postgresql`, or set SKILJ_LOCAL_PGBIN to \
         their directory"
    )]
    NoSystemPostgres,

    /// The installed server has no UTC time zone to read, so it would refuse
    /// every connection (`invalid value for parameter "TimeZone": "UTC"`).
    #[error("local Postgres: no UTC time zone at {path}: {fix}")]
    MissingTimezoneData {
        /// The zone file the server would read.
        path: PathBuf,
        /// How to provide it.
        fix: String,
    },

    /// The configured database name has characters other than ASCII
    /// letters, digits, `_` and `-`.
    #[error(
        "local Postgres: database name {database:?} must be ASCII letters, digits, '_' or '-'"
    )]
    InvalidDatabase {
        /// The refused name.
        database: String,
    },

    /// The password file exists but holds no password.
    #[error("local Postgres: password file {path} is empty")]
    EmptyPasswordFile {
        /// The password file.
        path: PathBuf,
    },

    /// Running as root, the data or socket directory is a symbolic link,
    /// which root would hand to the `postgres` user.
    #[error(
        "local Postgres: {path} is a symbolic link; running as root, local mode only uses a \
         real directory"
    )]
    SymbolicLink {
        /// The linked path.
        path: PathBuf,
    },

    /// A start failed while a server was already running on the data
    /// directory - another process's, or one a killed process left behind.
    /// Local mode never stops a server it didn't start
    /// (docs/architecture.md §259): stop it with the command given.
    #[error(
        "local Postgres: a server is already running on this data directory, or a killed \
         process left one running; stop it with `{stop_command}` (the start failed with: \
         {source})"
    )]
    InUse {
        /// The command that stops it.
        stop_command: String,
        /// What the start failed with.
        #[source]
        source: Box<Error>,
    },

    /// [`LocalPostgres::start_existing`] found the cluster but not the
    /// database in it.
    #[error("local Postgres: the data directory has no database {database:?} yet")]
    NoDatabase {
        /// The configured database.
        database: String,
    },

    /// The data directory's `PG_VERSION` names a major the embedded backend
    /// has no pinned release for: it opens 18 and 19 data directories only.
    #[error(
        "local Postgres: {data_dir} was created by PostgreSQL {found:?}, and local mode opens \
         PostgreSQL 18 and 19 data directories only; move its data to a new data directory \
         with a dump and restore (docs/postgres-compatibility.md, \"Local mode\")"
    )]
    UnsupportedPostgresMajor {
        /// The data directory.
        data_dir: PathBuf,
        /// What its `PG_VERSION` holds, trimmed.
        found: String,
    },

    /// An existing data directory allows `trust` logins.
    #[error(
        "local Postgres: {path} allows `trust` logins, which let any local process in as \
         superuser without a password; this data directory was initialized by an earlier \
         development build - move it aside and start again"
    )]
    TrustAuthentication {
        /// The data directory's `pg_hba.conf`.
        path: PathBuf,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "skilj-local-unit-{label}-{}",
            skilj_core::shared::generate_token_id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("data.pgpass")
    }

    /// CODE-11: a data directory that isn't UTF-8 is kept as given, not
    /// read as another one.
    #[cfg(unix)]
    #[test]
    fn a_data_directory_that_is_not_utf8_is_kept_as_given() {
        use std::os::unix::ffi::OsStringExt;
        let dir = std::ffi::OsString::from_vec(b"/tmp/skilj-\xff-data".to_vec());
        let config =
            LocalConfig::from_vars(|name| (name == "SKILJ_LOCAL_DATA_DIR").then(|| dir.clone()))
                .unwrap();
        assert_eq!(config.data_dir, PathBuf::from(dir));
    }

    /// CODE-14: `.lock` is appended to the data directory's whole name, so
    /// a data directory named `x.lock` isn't its own lock file, and a
    /// trailing separator doesn't put the file inside the directory.
    #[test]
    fn the_lock_file_is_the_whole_name_and_lock() {
        assert_eq!(
            lock_file(Path::new("/d/x.lock")),
            Path::new("/d/x.lock.lock")
        );
        assert_eq!(lock_file(Path::new("/d/data/")), Path::new("/d/data.lock"));
        assert_eq!(
            lock_file(Path::new("/d/data.v1")),
            Path::new("/d/data.v1.lock")
        );
        assert_eq!(
            lock_file(Path::new("postgresql")),
            Path::new("postgresql.lock")
        );
    }

    /// CODEX-14: a cleanup removes `<data_dir>.log` only as a file. A
    /// directory there - another application's, made while the start ran -
    /// stays, and the rest of the cleanup still happens, by shutdown or
    /// drop and by a failed start. Only a directory created exclusively is
    /// a start's own.
    #[test]
    fn a_cleanup_removes_the_log_only_as_a_file() {
        let data_dir = temp_path("log-dir").with_extension("");
        let sockets = data_dir.with_extension("sockets");
        let log = data_dir.with_extension("log");
        assert!(create_dir_exclusive(&sockets).unwrap());
        assert!(!create_dir_exclusive(&sockets).unwrap(), "not made twice");
        std::fs::create_dir_all(&log).unwrap();
        std::fs::write(log.join("keep"), "the application's").unwrap();
        assert!(!create_file_exclusive(&log).unwrap());
        let made = [Made::Dir(sockets.clone()), Made::File(log.clone())];
        let files = || {
            std::fs::create_dir_all(data_dir.join("base")).unwrap();
            std::fs::write(password_file(&data_dir), "secret").unwrap();
            std::fs::create_dir_all(&sockets).unwrap();
            std::fs::write(sockets.join(".s.PGSQL.5432.lock"), "").unwrap();
        };
        let removed = |how: &str| {
            assert!(!data_dir.exists(), "{how} kept the data directory");
            assert!(
                !password_file(&data_dir).exists(),
                "{how} kept the password"
            );
            assert!(!sockets.exists(), "{how} kept the socket directory");
            assert!(log.join("keep").exists(), "{how} removed a log directory");
        };
        files();
        remove_local_files(&data_dir, &made).expect("a directory at the log is no failure");
        removed("a shutdown");
        files();
        let config = LocalConfig {
            data_dir: data_dir.clone(),
            port: None,
            database: DEFAULT_DATABASE.to_string(),
            cleanup: true,
        };
        clean_up_failed_start(&config, true, true, &made);
        removed("a failed start");
        // A log file this start made goes.
        std::fs::remove_dir_all(&log).unwrap();
        assert!(create_file_exclusive(&log).unwrap());
        remove_local_files(&data_dir, &made).unwrap();
        assert!(!log.exists());
    }

    #[test]
    fn a_first_start_generates_a_random_password() {
        let first = load_or_create_password(&temp_path("a")).unwrap();
        let second = load_or_create_password(&temp_path("b")).unwrap();
        assert_eq!(first.len(), 64, "256 bits, hex-encoded");
        assert_ne!(first, second);
    }

    #[test]
    fn a_later_start_reads_the_same_password_back() {
        let path = temp_path("reuse");
        let created = load_or_create_password(&path).unwrap();
        assert_eq!(load_or_create_password(&path).unwrap(), created);
    }

    #[cfg(unix)]
    #[test]
    fn the_password_file_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let path = temp_path("mode");
        load_or_create_password(&path).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[cfg(unix)]
    #[test]
    fn an_existing_world_readable_file_is_narrowed() {
        use std::os::unix::fs::PermissionsExt;
        let path = temp_path("narrow");
        std::fs::write(&path, "existing-password\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(load_or_create_password(&path).unwrap(), "existing-password");
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn an_empty_password_file_is_refused() {
        let path = temp_path("empty");
        std::fs::write(&path, "\n").unwrap();
        assert!(matches!(
            load_or_create_password(&path),
            Err(Error::EmptyPasswordFile { .. })
        ));
    }

    #[test]
    fn a_data_directory_with_trust_logins_is_refused() {
        let dir = temp_path("hba").with_extension("");
        std::fs::create_dir_all(&dir).unwrap();
        let hba = dir.join("pg_hba.conf");
        std::fs::write(&hba, "# trust is mentioned in a comment only\nlocal all all peer\nhost all all 127.0.0.1/32 scram-sha-256\n").unwrap();
        assert!(refuse_trust_authentication(&dir).is_ok());
        std::fs::write(&hba, "host all all 127.0.0.1/32 trust\n").unwrap();
        assert!(matches!(
            refuse_trust_authentication(&dir),
            Err(Error::TrustAuthentication { .. })
        ));
    }

    #[test]
    fn a_bundled_time_zone_database_needs_its_own_utc() {
        let install = temp_path("tz-bundled").with_extension("install");
        let zones = install.join("share").join("timezone");
        std::fs::create_dir_all(&zones).unwrap();
        // The system has UTC, but a bundled build never reads it.
        let system = temp_path("tz-system").with_extension("zoneinfo");
        std::fs::create_dir_all(&system).unwrap();
        std::fs::write(system.join("UTC"), "TZif").unwrap();
        let (path, fix) = missing_utc_zone(&install, &system).expect("UTC missing");
        assert_eq!(path, zones.join("UTC"));
        assert!(fix.contains("#263"), "{fix}");
        std::fs::write(zones.join("UTC"), "TZif").unwrap();
        assert!(missing_utc_zone(&install, &system).is_none());
    }

    #[test]
    fn any_other_build_needs_the_system_utc() {
        let install = temp_path("tz-plain").with_extension("install");
        std::fs::create_dir_all(install.join("share")).unwrap();
        let system = temp_path("tz-none").with_extension("zoneinfo");
        let (path, fix) = missing_utc_zone(&install, &system).expect("UTC missing");
        assert_eq!(path, system.join("UTC"));
        assert!(fix.contains("tzdata"), "{fix}");
        std::fs::create_dir_all(&system).unwrap();
        std::fs::write(system.join("UTC"), "TZif").unwrap();
        assert!(missing_utc_zone(&install, &system).is_none());
    }

    #[test]
    fn the_versions_are_pinned_per_major() {
        use postgresql_embedded::Version;
        let new = postgres_version();
        assert!(new.matches(&Version::new(19, 0, 0)));
        assert!(!new.matches(&Version::new(18, 6, 0)));
        assert!(!new.matches(&Version::new(19, 0, 1)));
        assert!(!new.matches(&Version::new(20, 0, 0)));
        let eighteen = pinned_version(18).expect("18 is opened");
        assert!(eighteen.matches(&Version::new(18, 6, 0)));
        // 18.6.1 drops its bundled UTC timezone on extraction (upstream #263).
        assert!(!eighteen.matches(&Version::new(18, 6, 1)));
        assert_eq!(pinned_version(19), Some(new));
        assert_eq!(pinned_version(17), None);
        assert_eq!(pinned_version(20), None);
    }

    /// A data directory runs on the pin of the major that created it; a new
    /// one on 19; anything else is refused before a server is installed.
    #[test]
    fn the_data_directory_picks_its_major() {
        use postgresql_embedded::Version;
        let data_dir = || {
            let dir = temp_path("major").with_extension("");
            std::fs::create_dir_all(&dir).unwrap();
            dir
        };
        let with = |content: &str| {
            let dir = data_dir();
            std::fs::write(dir.join("PG_VERSION"), content).unwrap();
            dir
        };
        let none = data_dir();
        assert_eq!(version_for(&none).unwrap(), postgres_version());
        let missing = temp_path("major-missing").with_extension("");
        assert_eq!(version_for(&missing).unwrap(), postgres_version());
        assert!(version_for(&with("18\n"))
            .unwrap()
            .matches(&Version::new(18, 6, 0)));
        assert_eq!(version_for(&with("19\n")).unwrap(), postgres_version());
        for found in ["17\n", "", "garbage"] {
            match version_for(&with(found)) {
                Err(Error::UnsupportedPostgresMajor { found: got, .. }) => {
                    assert_eq!(got, found.trim());
                }
                other => panic!("PG_VERSION {found:?}: {other:?}"),
            }
        }
        let unreadable = data_dir();
        std::fs::create_dir(unreadable.join("PG_VERSION")).unwrap();
        assert!(matches!(version_for(&unreadable), Err(Error::Io { .. })));
    }
}
