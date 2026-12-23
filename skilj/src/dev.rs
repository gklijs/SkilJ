//! Seeding a development database: bounded contexts, an admin [`Role`]
//! with access to them, and REST command tokens (docs/architecture.md
//! §220).
//!
//! This is the shortcut the template's and `skilj-demo`'s servers take
//! so a fresh checkout runs with one command. It writes the role and its
//! grants straight into the database, which a production deployment
//! doesn't do: there a human claims the once-only bootstrap secret
//! [`SkiljBuilder::build`](crate::SkiljBuilder::build) prints, to create
//! the first superadmin, and grants everything else over the GraphQL
//! admin console (docs/architecture.md §109).
//!
//! ```no_run
//! # async fn run(database_url: String) -> Result<(), Box<dyn std::error::Error>> {
//! use skilj::Skilj;
//!
//! let admin = skilj::dev::seed_admin(&database_url, "wallet admin", &["wallet"]).await?;
//! let (skilj, _report) = Skilj::builder(database_url)
//!     .reconciliation_role(admin.external_subject())
//!     .build()
//!     .await?;
//! let token = admin.create_command_token("wallet", "Deposit").await?;
//! println!("send as `authorization: Bearer {token}`");
//! # Ok(())
//! # }
//! ```

use jiff::Timestamp;
use skilj_core::access_control::{
    self, AccessLevel, EventReadStartPosition, Role, RoleAccessMapping, RoleStatus,
};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus};
use skilj_core::shared::{try_generate_token_id, try_generate_token_secret};
use skilj_core::Error;

/// Where the application's configuration runs: what its `configure`
/// function (the template's, in `src/lib.rs`) is given by the server and by
/// [`crate::doctor::run`] alike, so both configure the builder the same way
/// (docs/architecture.md §259).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Setup {
    /// The database the builder connects to; `None` for a doctor run that
    /// checks no database.
    pub database_url: Option<String>,
    /// Local mode's data directory, when local mode runs or would: key
    /// files go next to it.
    pub local_data_dir: Option<std::path::PathBuf>,
    /// Whether a missing key file may be created. `false` for doctor, which
    /// writes nothing: open key files with
    /// [`KeyFileProvider::open_without_creating`](crate::KeyFileProvider::open_without_creating)
    /// then, and hold a missing blind index key in memory only.
    pub create_key_files: bool,
}

impl Setup {
    /// For the server: key files are created when missing.
    pub fn server(
        database_url: impl Into<String>,
        local_data_dir: Option<std::path::PathBuf>,
    ) -> Self {
        Self {
            database_url: Some(database_url.into()),
            local_data_dir,
            create_key_files: true,
        }
    }

    /// For doctor: nothing is created.
    pub fn doctor(
        database_url: Option<String>,
        local_data_dir: Option<std::path::PathBuf>,
    ) -> Self {
        Self {
            database_url,
            local_data_dir,
            create_key_files: false,
        }
    }
}

/// An admin [`Role`] made by [`seed_admin`], with Admin access to each of
/// its bounded contexts.
pub struct DevAdmin {
    pool: Pool,
    role: Role,
    mappings: Vec<RoleAccessMapping>,
}

/// Connects to `database_url`, migrates it, creates each of
/// `bounded_contexts` that doesn't exist yet, and creates a new [`Role`]
/// named `name` with Admin access to all of them.
///
/// Each call makes a new role, with a random external subject, so it is
/// safe to run on every start against the same database. Pass the role
/// to [`SkiljBuilder::reconciliation_role`](crate::SkiljBuilder::reconciliation_role)
/// so `build()` can register types onto those bounded contexts.
///
/// A bounded context that is no longer [`Active`](BoundedContextStatus::Active)
/// (archived, for instance) is skipped: no grant is created on it, and it
/// is absent from the returned [`DevAdmin`]'s mappings. `build()` then
/// reports its types as `skipped_no_access` and succeeds, the same as any
/// other context the reconciliation role has no grant on. This matches
/// [`access_control::grant_role_access_mapping`], which refuses to grant
/// onto a non-active context - without this check `seed_admin` would
/// silently manufacture a grant the granting rules exist to prevent, and
/// the next `build()` would fail hard with `bounded_context_archived`
/// instead of skipping.
pub async fn seed_admin(
    database_url: &str,
    name: &str,
    bounded_contexts: &[&str],
) -> Result<DevAdmin, Error> {
    let pool = db::connect_with(database_url, db::PgPoolOptions::new().max_connections(2)).await?;
    db::migrate(&pool).await?;

    for bounded_context in bounded_contexts {
        if db::get_bounded_context(&pool, bounded_context)
            .await?
            .is_none()
        {
            db::insert_bounded_context(
                &pool,
                &BoundedContext {
                    name: (*bounded_context).to_string(),
                    status: BoundedContextStatus::Active,
                    created_at: Timestamp::now(),
                    created_by: ContextCreator::SystemCreator,
                    template: None,
                },
            )
            .await?;
        }
    }

    let id = try_generate_token_id()?;
    let role = Role {
        identity_subject_key: None,
        external_subject: format!("dev-admin-{id}"),
        id,
        name: name.to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: Timestamp::now(),
        revoked_at: None,
    };
    db::insert_role(&pool, &role).await?;

    let mut mappings = Vec::with_capacity(bounded_contexts.len());
    for bounded_context in bounded_contexts {
        let bounded_context = db::get_bounded_context(&pool, bounded_context)
            .await?
            .ok_or_else(Error::row_not_found)?;
        if bounded_context.status != BoundedContextStatus::Active {
            tracing::warn!(
                bounded_context = %bounded_context.name,
                status = ?bounded_context.status,
                "seed_admin skips a non-active bounded context; \
                 build() will report its types as skipped_no_access",
            );
            continue;
        }
        let mapping = RoleAccessMapping {
            role: role.clone(),
            bounded_context,
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: Timestamp::now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(&pool, &mapping).await?;
        mappings.push(mapping);
    }

    Ok(DevAdmin {
        pool,
        role,
        mappings,
    })
}

impl DevAdmin {
    /// The role's external subject: what a JWT's `sub` names to act as
    /// it over GraphQL, and what
    /// [`SkiljBuilder::reconciliation_role`](crate::SkiljBuilder::reconciliation_role)
    /// takes.
    pub fn external_subject(&self) -> &str {
        &self.role.external_subject
    }

    /// The role itself.
    pub fn role(&self) -> &Role {
        &self.role
    }

    /// Mints a REST command token for `command_type` in
    /// `bounded_context`, returned as the `<id>.<secret>` an
    /// `authorization: Bearer` header carries.
    ///
    /// The command type must already be registered - call this after
    /// [`SkiljBuilder::build`](crate::SkiljBuilder::build). An
    /// unregistered command type, or a bounded context [`seed_admin`]
    /// wasn't given, is `Error::Database(sqlx::Error::RowNotFound)`.
    pub async fn create_command_token(
        &self,
        bounded_context: &str,
        command_type: &str,
    ) -> Result<String, Error> {
        let mapping = self
            .mappings
            .iter()
            .find(|m| m.bounded_context.name == bounded_context)
            .ok_or_else(Error::row_not_found)?;
        let command_type = db::get_command_type(&self.pool, bounded_context, command_type)
            .await?
            .ok_or_else(Error::row_not_found)?;
        let token = access_control::create_command_token(
            mapping,
            &command_type,
            try_generate_token_id()?,
            try_generate_token_secret()?,
            None,
            Timestamp::now(),
        )?;
        db::insert_command_token(&self.pool, &token).await?;
        Ok(format!("{}.{}", token.id, token.secret))
    }

    /// Mints a REST event read token for `event_type` in
    /// `bounded_context`, returned as the `<id>.<secret>` an
    /// `authorization: Bearer` header carries: the credential
    /// `GET /v1/events/consume` and a bridge such as `skilj-temporal`'s
    /// `EventTypeMapping` take.
    ///
    /// `from` says where the token's first read starts.
    /// [`ReadFrom::Now`] is pinned when this is called: the token reads
    /// the events committed after this call, however late its first read
    /// comes. (A token minted over GraphQL with `LATEST` anchors at its
    /// first read instead, so it skips whatever was committed between
    /// minting and that read.) Mint it before the server takes requests,
    /// so no write is in flight while the position is taken.
    ///
    /// Development only, like the rest of this module. The event type
    /// must be registered - call this after
    /// [`SkiljBuilder::build`](crate::SkiljBuilder::build) - and must
    /// declare `event_read_allowed()`, which the read itself enforces. An
    /// unregistered event type, or a bounded context [`seed_admin`]
    /// wasn't given, is `Error::Database(sqlx::Error::RowNotFound)`.
    pub async fn create_event_read_token(
        &self,
        bounded_context: &str,
        event_type: &str,
        from: ReadFrom,
    ) -> Result<String, Error> {
        let mapping = self
            .mappings
            .iter()
            .find(|m| m.bounded_context.name == bounded_context)
            .ok_or_else(Error::row_not_found)?;
        let event_type = db::get_event_type(&self.pool, bounded_context, event_type)
            .await?
            .ok_or_else(Error::row_not_found)?;
        let (start_from, start_at_sequence) = match from {
            ReadFrom::Beginning => (EventReadStartPosition::Beginning, None),
            // Reads start strictly after the given sequence; -1 when the
            // bounded context has no events yet.
            ReadFrom::Now => (
                EventReadStartPosition::AtSequence,
                Some(
                    db::latest_sequence(&self.pool, bounded_context)
                        .await?
                        .unwrap_or(-1),
                ),
            ),
        };
        let token = access_control::create_event_read_token(
            mapping,
            &event_type,
            try_generate_token_id()?,
            try_generate_token_secret()?,
            None,
            Some(start_from),
            start_at_sequence,
            None,
            Timestamp::now(),
        )?;
        db::insert_event_read_token(&self.pool, &token).await?;
        Ok(format!("{}.{}", token.id, token.secret))
    }

    /// Closes the database connections it holds. Dropping it closes them
    /// too, without waiting.
    pub async fn close(self) {
        self.pool.close().await;
    }
}

/// Where an event read token from [`DevAdmin::create_event_read_token`]
/// starts reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReadFrom {
    /// From the first event of its type.
    Beginning,
    /// From the events committed after the token was minted, pinned at
    /// minting time: what was committed before is skipped, what comes
    /// after is read, however late the first read is.
    Now,
}
