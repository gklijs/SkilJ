//! Whether an application's registered types will work, checked before a
//! server starts (docs/architecture.md §259).
//!
//! [`SkiljBuilder::doctor`] reports every problem it finds as a
//! [`Finding`] with a stable code, instead of stopping at the first the
//! way [`SkiljBuilder::build`] does: what `build()` would refuse about the
//! configuration and the declarations, without a database; and, with one,
//! every registered type against the one stored, the registrations a
//! missing grant would skip, the stored blind tags and data keys, and
//! [`SkiljBuilder::preflight`]'s report. It never writes: every connection
//! it opens is read-only, as the preflight's are, and it starts nothing.
//!
//! [`run`] is the command-line front end an application's `doctor` binary
//! calls (the template's `src/bin/doctor.rs`): it reads `DATABASE_URL`, or
//! starts local mode's existing data with `--local`, and prints the report
//! as text or, with `--format json`, as JSON. It exits 1 when a finding is
//! an error, 0 otherwise, and 2 for a usage error.
//!
//! What doctor can't predict, because only writing shows it: folding the
//! history into a new synchronous projection, migrations and index builds,
//! the database role's permissions, and a key provider's writes.

use crate::{
    decide_command_type, decide_event_type, declared_command_type, declared_event_type,
    default_pool_options, invalid_blob_declaration, ConfigRefusal, DisplacedDeclaration,
    RegisteredCommandType, RegisteredEventType, RegisteredProjection, SchemaChanges, SkiljBuilder,
    TypeDecision,
};
use serde::Serialize;
use skilj_core::db::{Pool, RegistrationTable};
use skilj_core::error::SkiljRejection;
use skilj_core::event_store::{BoundedContext, DeclarationProblem};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// [`Report::version`]: the version of the report's own layout.
pub const REPORT_VERSION: u32 = 1;

/// How serious a [`Finding`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Severity {
    /// `build()` would refuse it or skip a registration: doctor exits 1.
    Error,
    /// Starts, but likely not what was meant.
    Warning,
    /// Worth knowing; nothing to fix.
    Info,
}

impl Severity {
    fn as_str(self) -> &'static str {
        match self {
            Severity::Error => "error",
            Severity::Warning => "warning",
            Severity::Info => "info",
        }
    }
}

/// Whether the report covers a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DatabaseCheck {
    /// Doctor connected and compared the registrations with it.
    Checked,
    /// Only the checks that need no database ran.
    NotChecked,
}

/// One problem, or one thing doctor couldn't check.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct Finding {
    /// How serious it is.
    pub severity: Severity,
    /// The stable code, listed in `skilj/src/error_codes.md`.
    pub code: String,
    /// The bounded context it is about, if one.
    pub bounded_context: Option<String>,
    /// `event_type`, `command_type`, `projection`, `snapshot` or
    /// `blind_tag`, when it is about one registration.
    pub kind: Option<String>,
    /// That registration's name (a blind tag's tag key).
    pub name: Option<String>,
    /// The fields, or tag keys, it names.
    pub fields: Vec<String>,
    /// What was found. The wording isn't stable; the code is.
    pub message: String,
    /// What to change, in one line, when a guide section explains the code.
    pub hint: Option<String>,
    /// The agent guide section that explains the code, `<skill>#<anchor>`.
    pub guide: Option<String>,
}

impl Finding {
    fn new(severity: Severity, code: &str, message: impl Into<String>) -> Self {
        let guidance = skilj_core::error::guidance(code);
        Self {
            severity,
            code: code.to_string(),
            bounded_context: None,
            kind: None,
            name: None,
            fields: Vec::new(),
            message: message.into(),
            hint: guidance.map(|g| g.hint.to_string()),
            guide: guidance.map(|g| g.guide.to_string()),
        }
    }

    /// An error with doctor's own code.
    fn error(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(Severity::Error, code, message)
    }

    /// A warning with doctor's own code.
    fn warning(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(Severity::Warning, code, message)
    }

    /// Information with doctor's own code.
    fn info(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(Severity::Info, code, message)
    }

    /// What `error` says, with its code.
    fn of(severity: Severity, error: &skilj_core::Error) -> Self {
        Self::new(severity, error.code(), error.to_string())
    }

    /// A code another report gave, such as a preflight refusal's.
    fn forwarded(severity: Severity, code: &str, message: impl Into<String>) -> Self {
        Self::new(severity, code, message)
    }

    fn at(mut self, bounded_context: &str, kind: &str, name: &str) -> Self {
        self.bounded_context = Some(bounded_context.to_string());
        self.kind = Some(kind.to_string());
        self.name = Some(name.to_string());
        self
    }

    fn in_context(mut self, bounded_context: &str) -> Self {
        self.bounded_context = Some(bounded_context.to_string());
        self
    }

    fn with_fields(mut self, fields: Vec<String>) -> Self {
        self.fields = fields;
        self
    }

    /// What makes two findings the same one.
    fn same_as(&self, other: &Finding) -> bool {
        self.code == other.code
            && self.bounded_context == other.bounded_context
            && self.kind == other.kind
            && self.name == other.name
            && self.fields == other.fields
            && self.message == other.message
    }
}

impl std::fmt::Display for Finding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}[{}]", self.severity.as_str(), self.code)?;
        let mut place = Vec::new();
        if let Some(bc) = &self.bounded_context {
            place.push(bc.clone());
        }
        if let (Some(kind), Some(name)) = (&self.kind, &self.name) {
            place.push(format!("{kind} {name}"));
        }
        if !place.is_empty() {
            write!(f, " {}", place.join(": "))?;
        }
        if !self.fields.is_empty() {
            write!(f, " ({})", self.fields.join(", "))?;
        }
        write!(f, ": {}", self.message)?;
        if let Some(hint) = &self.hint {
            write!(f, "\n  hint: {hint}")?;
        }
        if let Some(guide) = &self.guide {
            write!(f, "\n  guide: {guide}")?;
        }
        Ok(())
    }
}

/// What [`SkiljBuilder::doctor`] found.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct Report {
    /// [`REPORT_VERSION`].
    pub version: u32,
    /// Whether a database was checked.
    pub database: DatabaseCheck,
    /// Every finding, errors, warnings and information alike, in the order
    /// found.
    pub findings: Vec<Finding>,
    /// [`SkiljBuilder::preflight`]'s report for the same builder, unedited:
    /// `None` without a database, or when the configuration is one
    /// `preflight()` refuses. Its verdict is about starting; doctor's own
    /// is its findings ([`Report::has_errors`]).
    pub preflight: Option<skilj_core::preflight::PreflightReport>,
}

impl Report {
    /// Whether any finding is an error: what makes doctor exit 1.
    pub fn has_errors(&self) -> bool {
        self.findings.iter().any(|f| f.severity == Severity::Error)
    }

    /// The findings with `code`.
    pub fn with_code<'a>(&'a self, code: &'a str) -> impl Iterator<Item = &'a Finding> + 'a {
        self.findings.iter().filter(move |f| f.code == code)
    }

    /// 1 when [`has_errors`](Self::has_errors), 0 otherwise.
    pub fn exit_code(&self) -> std::process::ExitCode {
        if self.has_errors() {
            std::process::ExitCode::FAILURE
        } else {
            std::process::ExitCode::SUCCESS
        }
    }

    /// The report as JSON.
    pub fn to_json(&self) -> String {
        serde_json::to_string_pretty(self).expect("a report always serialises")
    }

    fn count(&self, severity: Severity) -> usize {
        self.findings
            .iter()
            .filter(|f| f.severity == severity)
            .count()
    }
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for finding in &self.findings {
            writeln!(f, "{finding}")?;
        }
        if let Some(preflight) = &self.preflight {
            writeln!(
                f,
                "preflight: {:?}: {}",
                preflight.verdict,
                preflight.summary()
            )?;
        }
        write!(
            f,
            "doctor: {} error(s), {} warning(s), {} note(s); database {}",
            self.count(Severity::Error),
            self.count(Severity::Warning),
            self.count(Severity::Info),
            match self.database {
                DatabaseCheck::Checked => "checked",
                DatabaseCheck::NotChecked => "not checked",
            }
        )
    }
}

/// What [`SkiljBuilder::doctor`] checks.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Options {
    bounded_contexts: Option<Vec<String>>,
    check_database: bool,
    reconciliation_role: Option<String>,
    /// The application's own configuration failed ([`run`]): the checks
    /// that need it are not checked.
    configuration_failed: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self::new()
    }
}

impl Options {
    /// Checks the database the builder's URL names, with no list of
    /// bounded contexts.
    pub fn new() -> Self {
        Self {
            bounded_contexts: None,
            check_database: true,
            reconciliation_role: None,
            configuration_failed: false,
        }
    }

    /// The bounded contexts the server creates and grants its
    /// reconciliation role (the template's `BOUNDED_CONTEXTS`). Without a
    /// reconciliation role to check the grants of, a registration in a
    /// bounded context this list lacks is reported as skipped.
    pub fn bounded_contexts<S: Into<String>>(mut self, names: impl IntoIterator<Item = S>) -> Self {
        self.bounded_contexts = Some(names.into_iter().map(Into::into).collect());
        self
    }

    /// Whether to connect to the database at all; `false` runs only the
    /// checks that need none.
    pub fn check_database(mut self, check: bool) -> Self {
        self.check_database = check;
        self
    }

    /// The reconciliation role whose grants to check when the builder
    /// configures none (`SKILJ_RECONCILIATION_ROLE` for [`run`]). The
    /// embedded preflight report uses the builder's own, unchanged.
    pub fn reconciliation_role(mut self, external_subject: impl Into<String>) -> Self {
        self.reconciliation_role = Some(external_subject.into());
        self
    }

    fn configuration_failed(mut self, failed: bool) -> Self {
        self.configuration_failed = failed;
        self
    }
}

/// The codes whose checks read the application's configuration (keys,
/// pool, federation), not its registrations: not checked when that
/// configuration failed.
const CONFIGURATION_CODES: &[&str] = &[
    "invalid_pool_size",
    "blind_index_key_missing",
    "invalid_master_key_configuration",
    "invalid_federation_options",
    "encryption_master_key_not_configured",
];

/// The SQLSTATEs of a schema older than what a read selects: an undefined
/// column, table or schema.
fn unreadable_before_upgrade(err: &skilj_core::Error) -> bool {
    matches!(err, skilj_core::Error::Database(e)
        if e.as_database_error().and_then(|d| d.code()).as_deref()
            .is_some_and(|code| matches!(code, "42703" | "42P01" | "3F000")))
}

/// The findings so far, each once.
struct Findings {
    list: Vec<Finding>,
    skip_configuration: bool,
}

impl Findings {
    fn push(&mut self, finding: Finding) {
        if self.skip_configuration && CONFIGURATION_CODES.contains(&finding.code.as_str()) {
            return;
        }
        if !self.list.iter().any(|f| f.same_as(&finding)) {
            self.list.push(finding);
        }
    }

    fn has_code(&self, code: &str) -> bool {
        self.list.iter().any(|f| f.code == code)
    }

    fn database_error(&mut self, what: &str, err: &skilj_core::Error) {
        self.push(Finding::error("database_error", format!("{what}: {err}")));
    }
}

/// `kind` as a type label in a message: `event type`.
fn label(kind: &str) -> &'static str {
    match kind {
        "event_type" => "event type",
        "command_type" => "command type",
        "projection" => "projection",
        "snapshot" => "snapshot",
        _ => "blind tag",
    }
}

/// A finding for one declaration problem of `kind` `name` in `bc`.
fn problem_finding(problem: DeclarationProblem, bc: &str, kind: &str, name: &str) -> Finding {
    let error = if problem.blob {
        invalid_blob_declaration(label(kind), bc, name, problem.error)
    } else {
        problem.error
    };
    let mut message = if problem.blob {
        error.to_string()
    } else {
        format!("{} {name} in bounded context {bc}: {error}", label(kind))
    };
    if let Some(detail) = problem.detail {
        message = format!("{message}: {detail}");
    }
    Finding::new(Severity::Error, error.code(), message)
        .at(bc, kind, name)
        .with_fields(problem.fields)
}

/// A bounded context that isn't stored yet, as startup would create it.
fn new_bounded_context(name: &str) -> BoundedContext {
    BoundedContext {
        name: name.to_string(),
        status: skilj_core::event_store::BoundedContextStatus::Active,
        created_at: jiff::Timestamp::now(),
        created_by: skilj_core::bootstrap::ContextCreator::SystemCreator,
        template: None,
    }
}

/// An active, unscoped Admin grant on `bc`, held in memory only: what the
/// startup decision needs past the grant check doctor makes separately.
fn admin_mapping(bc: &BoundedContext) -> skilj_core::access_control::RoleAccessMapping {
    let now = jiff::Timestamp::now();
    skilj_core::access_control::RoleAccessMapping {
        role: skilj_core::access_control::Role {
            identity_subject_key: None,
            id: "doctor".to_string(),
            external_subject: "doctor".to_string(),
            name: "doctor".to_string(),
            superadmin: false,
            status: skilj_core::access_control::RoleStatus::Active,
            created_at: now,
            revoked_at: None,
        },
        bounded_context: bc.clone(),
        level: skilj_core::access_control::AccessLevel::Admin,
        can_read_sensitive: false,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: skilj_core::access_control::RoleStatus::Active,
        created_at: now,
        revoked_at: None,
    }
}

/// `registered`'s own declaration, in a bounded context of its name.
fn own_event_type(
    bc: &str,
    name: &str,
    registered: &RegisteredEventType,
) -> skilj_core::event_store::EventType {
    declared_event_type(
        &new_bounded_context(bc),
        name,
        registered,
        (
            registered.sensitive_fields.clone(),
            registered.private_fields.clone(),
            registered.owner_tag_key.clone(),
        ),
        registered.blob_fields.clone(),
    )
}

fn own_command_type(
    bc: &str,
    name: &str,
    registered: &RegisteredCommandType,
) -> skilj_core::event_store::CommandType {
    declared_command_type(
        &new_bounded_context(bc),
        name,
        registered,
        (
            registered.sensitive_fields.clone(),
            registered.private_fields.clone(),
            registered.owner_tag_key.clone(),
        ),
        registered.blob_fields.clone(),
    )
}

fn sorted<V>(map: &HashMap<(String, String), V>) -> Vec<(&String, &String, &V)> {
    let mut entries: Vec<_> = map.iter().map(|((bc, name), v)| (bc, name, v)).collect();
    entries.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
    entries
}

/// What of `database_url` is kept out of messages (CODEX-5): the password,
/// wherever the database client reads one - the user information, and
/// every query parameter whose name, decoded as the client decodes it, is
/// `password` - as written, as the URL parser spells it and decoded,
/// longest first; and each such parameter as written, `name=value`, with
/// its replacement, so its value is redacted whatever its length.
struct UrlSecrets {
    passwords: Vec<String>,
    parameters: Vec<(String, String)>,
}

/// The [`UrlSecrets`] of `database_url`. Read twice: as SQLx reads it
/// (`url::Url` and its `query_pairs`, which decode names and values alike),
/// and from the text as written, so the original spelling of each is known
/// too - also when the URL doesn't parse.
fn url_secrets(database_url: &str) -> UrlSecrets {
    let mut written = Vec::new();
    let mut parameters = Vec::new();
    let mut query_password = |query: &str, written: &mut Vec<String>| {
        for pair in query.split('&') {
            let Some((name, value)) = pair.split_once('=') else {
                continue;
            };
            // As the URL parser and `form_urlencoded` read the name: tabs
            // and newlines dropped, `+` a space, `%XX` decoded.
            let read: String = name
                .chars()
                .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
                .collect();
            if percent_decoded(&read.replace('+', " ")) != "password" || value.is_empty() {
                continue;
            }
            written.push(value.to_string());
            written.push(value.replace('+', " "));
            parameters.push((pair.to_string(), format!("{name}=***")));
        }
    };
    if let Ok(url) = url::Url::parse(database_url) {
        if let Some(password) = url.password() {
            written.push(password.to_string());
        }
        for (name, value) in url.query_pairs() {
            if name == "password" {
                written.push(value.into_owned());
            }
        }
        if let Some(query) = url.query() {
            query_password(query, &mut written);
        }
    }
    if let Some((_, rest)) = database_url.split_once("://") {
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        if let Some((userinfo, _)) = authority.rsplit_once('@') {
            if let Some((_, password)) = userinfo.split_once(':') {
                written.push(password.to_string());
            }
        }
        if let Some((_, query)) = rest.split_once('?') {
            let query = query.split('#').next().unwrap_or_default();
            query_password(query, &mut written);
        }
    }
    let mut passwords: Vec<String> = written
        .iter()
        .map(|p| percent_decoded(p))
        .chain(written.iter().cloned())
        .filter(|p| !p.is_empty())
        .collect();
    passwords.sort_by(|a, b| b.len().cmp(&a.len()).then(a.cmp(b)));
    passwords.dedup();
    parameters.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then(a.cmp(b)));
    parameters.dedup();
    UrlSecrets {
        passwords,
        parameters,
    }
}

/// `text` with every `%XX` decoded; anything else is kept as is.
fn percent_decoded(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = (bytes[i] == b'%')
            .then(|| bytes.get(i + 1..i + 3))
            .flatten()
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match hex {
            Some(byte) => {
                decoded.push(byte);
                i += 3;
            }
            None => {
                decoded.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

/// `message` without `password`: wherever it stands in a URL, and
/// anywhere once it is long enough not to be part of an ordinary word.
fn redact(message: &str, password: &str) -> String {
    let message = message
        .replace(&format!(":{password}@"), ":***@")
        .replace(&format!("password={password}"), "password=***");
    if password.len() >= 8 {
        message.replace(password, "***")
    } else {
        message
    }
}

/// `findings` without the password of `database_url` in any message.
fn redact_findings(findings: &mut [Finding], database_url: &str) {
    let secrets = url_secrets(database_url);
    for finding in findings.iter_mut() {
        for (written, replacement) in &secrets.parameters {
            finding.message = finding.message.replace(written, replacement);
        }
        for password in &secrets.passwords {
            finding.message = redact(&finding.message, password);
        }
    }
}

impl SkiljBuilder {
    /// Checks whether this builder's types will work, without starting a
    /// server or writing anything (docs/architecture.md §259): every
    /// problem as a [`Finding`], never just the first. Never fails: a
    /// database that can't be reached is a `database_error` finding.
    pub async fn doctor(self, options: &Options) -> Report {
        let mut findings = Findings {
            list: Vec::new(),
            skip_configuration: options.configuration_failed,
        };
        let database_url = self.database_url.clone();
        self.static_checks(options, &mut findings);

        let mut database = DatabaseCheck::NotChecked;
        let mut preflight = None;
        let role = self
            .reconciliation_role
            .clone()
            .or_else(|| options.reconciliation_role.clone());
        if options.check_database {
            // The builder's own pool options, as preflight() connects:
            // a connection hook may decide what the role sees. A pool too
            // small to start with is reported above, and still reads.
            let pool_options = self
                .pool_options
                .clone()
                .unwrap_or_else(default_pool_options);
            let pool_options = if pool_options.get_max_connections() == 0 {
                pool_options.max_connections(1)
            } else {
                pool_options
            };
            match skilj_core::db::connect_read_only(
                &self.database_url,
                pool_options,
                self.statement_cache_capacity,
            )
            .await
            {
                Err(err) => {
                    findings.database_error(
                        "could not connect to the database",
                        &skilj_core::Error::Database(err),
                    );
                    command_warnings(&self, &HashMap::new(), &mut findings);
                }
                Ok(pool) => {
                    database = DatabaseCheck::Checked;
                    let stored_tag_keys = self
                        .database_checks(&pool, options, role.as_deref(), &mut findings)
                        .await;
                    command_warnings(&self, &stored_tag_keys, &mut findings);
                    let configuration_refused = !self.refusals(true).is_empty();
                    if options.configuration_failed {
                        findings.push(Finding::info(
                            "not_checked",
                            "preflight not run: the application's configuration failed",
                        ));
                    } else if configuration_refused {
                        findings.push(Finding::info(
                            "not_checked",
                            "preflight not run: preflight() refuses this configuration (see the \
                             errors above)",
                        ));
                    } else {
                        let schema_changes = self.schema_changes;
                        match self.preflight_on(&pool).await {
                            Ok(report) => {
                                embed_preflight(&report, schema_changes, &mut findings);
                                preflight = Some(report);
                            }
                            Err(err) => findings.database_error("the preflight failed", &err),
                        }
                    }
                    pool.close().await;
                }
            }
        } else {
            command_warnings(&self, &HashMap::new(), &mut findings);
            findings.push(Finding::info(
                "not_checked",
                "no database checked: nothing stored was compared",
            ));
        }
        if database == DatabaseCheck::NotChecked && options.check_database && role.is_some() {
            findings.push(Finding::info(
                "not_checked",
                "grants not checked: the database could not be read",
            ));
        }
        let mut list = findings.list;
        redact_findings(&mut list, &database_url);
        Report {
            version: REPORT_VERSION,
            database,
            findings: list,
            preflight,
        }
    }

    /// Everything doctor checks without a database.
    fn static_checks(&self, options: &Options, findings: &mut Findings) {
        // What build() refuses before connecting, but the blob fields,
        // which the declarations below report.
        for refusal in self.refusals(false) {
            findings.push(refusal_finding(refusal));
        }
        if let Err(err) = self.federation_naming() {
            findings.push(Finding::of(Severity::Error, &err));
        }

        // Two Rust types registered under one name: the last one wins.
        for displaced in &self.displaced {
            findings.push(
                Finding::error(
                    "duplicate_registration",
                    format!(
                        "{} {} in bounded context {} is registered by two Rust types, {} and \
                         then {}; build() keeps the last one",
                        label(displaced.kind),
                        displaced.name,
                        displaced.bounded_context,
                        displaced.displaced_type,
                        displaced.by_type
                    ),
                )
                .at(&displaced.bounded_context, displaced.kind, &displaced.name),
            );
            let (bc, name) = (&displaced.bounded_context, &displaced.name);
            match &displaced.declaration {
                DisplacedDeclaration::EventType(registered) => {
                    for problem in skilj_core::event_store::event_type_declaration_problems(
                        &own_event_type(bc, name, registered),
                        None,
                    ) {
                        findings.push(problem_finding(problem, bc, "event_type", name));
                    }
                }
                DisplacedDeclaration::CommandType(registered) => {
                    for problem in skilj_core::event_store::command_type_declaration_problems(
                        &own_command_type(bc, name, registered),
                        None,
                    ) {
                        findings.push(problem_finding(problem, bc, "command_type", name));
                    }
                    if let Some(finding) = approval_problem(registered, bc, name) {
                        findings.push(finding);
                    }
                }
                DisplacedDeclaration::Projection(registered) => {
                    for problem in projection_problems(registered, None) {
                        findings.push(problem_finding(problem, bc, "projection", name));
                    }
                }
                DisplacedDeclaration::Other => {}
            }
            // What the builder refuses about it, were it the one kept.
            for refusal in self.displaced_refusals(displaced) {
                findings.push(refusal_finding(refusal));
            }
        }

        // Every declaration on its own.
        for (bc, name, registered) in sorted(&self.event_types) {
            for problem in skilj_core::event_store::event_type_declaration_problems(
                &own_event_type(bc, name, registered),
                None,
            ) {
                findings.push(problem_finding(problem, bc, "event_type", name));
            }
        }
        for (bc, name, registered) in sorted(&self.command_types) {
            for problem in skilj_core::event_store::command_type_declaration_problems(
                &own_command_type(bc, name, registered),
                None,
            ) {
                findings.push(problem_finding(problem, bc, "command_type", name));
            }
            if let Some(finding) = approval_problem(registered, bc, name) {
                findings.push(finding);
            }
        }
        for (bc, name, registered) in sorted(&self.projections) {
            for problem in projection_problems(registered, None) {
                findings.push(problem_finding(problem, bc, "projection", name));
            }
            if !options.check_database {
                for consumed in &registered.consumed_event_types {
                    if !self
                        .event_types
                        .contains_key(&(bc.clone(), consumed.to_string()))
                    {
                        findings.push(
                            Finding::info(
                                "not_checked",
                                format!(
                                    "projection {name} consumes event type {consumed}, which this \
                                     application doesn't declare in bounded context {bc}; startup \
                                     skips the projection unless another application registered \
                                     it, which only a database shows"
                                ),
                            )
                            .at(bc, "projection", name)
                            .with_fields(vec![consumed.to_string()]),
                        );
                    }
                }
            }
        }

        // A type that needs a key provider at its first write.
        if self.key_service.is_none() {
            let mut types: Vec<_> = self
                .event_types
                .iter()
                .map(|((bc, name), t)| {
                    (bc, name, "event_type", &t.sensitive_fields, &t.blob_fields)
                })
                .chain(self.command_types.iter().map(|((bc, name), t)| {
                    (
                        bc,
                        name,
                        "command_type",
                        &t.sensitive_fields,
                        &t.blob_fields,
                    )
                }))
                .collect();
            types.sort_by(|a, b| (a.0, a.1, a.2).cmp(&(b.0, b.1, b.2)));
            for (bc, name, kind, sensitive, blob) in types {
                let mut fields: Vec<String> = sensitive.iter().map(|s| s.field.clone()).collect();
                fields.extend(
                    blob.iter()
                        .filter(|b| b.subject_key.is_some())
                        .map(|b| b.field.clone()),
                );
                if fields.is_empty() {
                    continue;
                }
                findings.push(
                    Finding::warning(
                        "encryption_master_key_not_configured",
                        format!(
                            "{} {name} in bounded context {bc} declares sensitive fields or blob \
                             fields with a subject, and no key_provider is configured: startup \
                             succeeds, but its first write needing the key is refused",
                            label(kind)
                        ),
                    )
                    .at(bc, kind, name)
                    .with_fields(fields),
                );
            }
        }

        // Without a role to check the grants of, the list of bounded
        // contexts the server grants stands in.
        let role = self
            .reconciliation_role
            .as_ref()
            .or(options.reconciliation_role.as_ref());
        if role.is_none() {
            if let Some(list) = &options.bounded_contexts {
                let used: BTreeSet<&String> = self
                    .event_types
                    .keys()
                    .chain(self.command_types.keys())
                    .chain(self.projections.keys())
                    .chain(self.blind_tags.keys())
                    .map(|(bc, _)| bc)
                    .collect();
                for bc in used {
                    if !list.contains(bc) {
                        findings.push(
                            Finding::error(
                                "skipped_no_access",
                                format!(
                                    "bounded context {bc} has registrations but isn't in the list \
                                     of bounded contexts the server creates and grants \
                                     (BOUNDED_CONTEXTS): startup skips all of them"
                                ),
                            )
                            .in_context(bc),
                        );
                    }
                }
                findings.push(Finding::info(
                    "not_checked",
                    "grants not checked: no reconciliation role is configured; the bounded \
                     contexts were checked against the list of those the server grants instead",
                ));
            } else {
                findings.push(Finding::info(
                    "not_checked",
                    "grants not checked: no reconciliation role is configured, and no list of \
                     bounded contexts was given",
                ));
            }
        } else if !options.check_database {
            findings.push(Finding::info(
                "not_checked",
                "grants not checked: they need a database",
            ));
        }
        if options.configuration_failed {
            findings.push(Finding::info(
                "not_checked",
                "the application's configuration failed: missing keys, the stored blind tags and \
                 the stored data keys were not checked",
            ));
        }
    }

    /// Everything doctor checks against the database `pool` reads; answers
    /// the tag keys each bounded context's stored event types map (`None`:
    /// unreadable).
    async fn database_checks(
        &self,
        pool: &Pool,
        options: &Options,
        role: Option<&str>,
        findings: &mut Findings,
    ) -> HashMap<String, Option<BTreeSet<String>>> {
        let mut checks = DatabaseChecks {
            builder: self,
            pool,
            findings,
            contexts: HashMap::new(),
            administered: HashMap::new(),
            blind_keys: HashMap::new(),
            role_id: None,
            nothing_stored: false,
            stored_tag_keys: HashMap::new(),
        };
        checks.run(options, role).await;
        checks.stored_tag_keys
    }
}

/// What startup refuses about `registered`'s approval policy, as it stores
/// it: a deadline that isn't in the future.
fn approval_problem(registered: &RegisteredCommandType, bc: &str, name: &str) -> Option<Finding> {
    let policy = registered.approval_policy.as_ref()?;
    policy
        .deadline_seconds
        .is_some_and(|seconds| seconds <= 0)
        .then(|| {
            Finding::of(
                Severity::Error,
                &skilj_core::approvals::Error::InvalidApprovalPolicy.into(),
            )
            .at(bc, "command_type", name)
        })
}

/// A configuration refusal as a finding.
fn refusal_finding(refusal: ConfigRefusal) -> Finding {
    let mut finding = Finding::of(Severity::Error, &refusal.error).with_fields(refusal.fields);
    finding.bounded_context = refusal.bounded_context;
    finding.kind = refusal.kind.map(str::to_string);
    finding.name = refusal.name;
    finding
}

fn projection_problems(
    registered: &RegisteredProjection,
    existing_schema: Option<&str>,
) -> Vec<DeclarationProblem> {
    skilj_core::projections::projection_declaration_problems(
        &registered.schema,
        registered.requires_capability,
        &registered.consumed_event_types,
        existing_schema,
    )
}

/// Doctor's checks against one database.
struct DatabaseChecks<'a> {
    builder: &'a SkiljBuilder,
    pool: &'a Pool,
    findings: &'a mut Findings,
    /// Each bounded context as stored; `None` when it isn't (yet).
    contexts: HashMap<String, Option<BoundedContext>>,
    /// Whether the reconciliation role administers each bounded context.
    administered: HashMap<String, bool>,
    /// Each bounded context's stored blind tag keys.
    blind_keys: HashMap<String, Vec<String>>,
    role_id: Option<String>,
    /// No skilj table exists yet: a database no instance has started on.
    nothing_stored: bool,
    stored_tag_keys: HashMap<String, Option<BTreeSet<String>>>,
}

/// What reading one bounded context gave.
enum Context {
    Stored(BoundedContext),
    New,
    Unreadable,
}

impl DatabaseChecks<'_> {
    async fn run(&mut self, options: &Options, role: Option<&str>) {
        let pool = self.pool;
        match skilj_core::db::relation_exists(pool, "bounded_contexts").await {
            Ok(exists) => self.nothing_stored = !exists,
            Err(err) => {
                self.findings
                    .database_error("could not read the database", &err);
                // Nothing stored was read: no command's tag key is
                // reported unmatched for want of it (CODE-15).
                for (bc, _, _) in sorted(&self.builder.command_types) {
                    self.stored_tag_keys.insert(bc.clone(), None);
                }
                return;
            }
        }
        if self.nothing_stored {
            self.findings.push(Finding::info(
                "not_checked",
                "no skilj instance has started on this database yet: nothing is stored to compare \
                 with",
            ));
        }

        if let Some(subject) = role {
            let roles = if self.nothing_stored {
                Ok(Vec::new())
            } else {
                skilj_core::db::list_roles(pool).await
            };
            match roles {
                Ok(roles) => {
                    match skilj_core::access_control::resolve_role_by_external_subject(
                        subject, &roles,
                    ) {
                        Ok(role) => self.role_id = Some(role.id.clone()),
                        Err(err) => self.findings.push(Finding::new(
                            Severity::Error,
                            err.code(),
                            format!("reconciliation role {subject}: {err}"),
                        )),
                    }
                }
                Err(err) if unreadable_before_upgrade(&err) => self.findings.push(Finding::info(
                    "not_checked",
                    "grants not checked: the roles can't be read until startup upgrades the \
                     database",
                )),
                Err(err) => self
                    .findings
                    .database_error("could not read the roles", &err),
            }
        }

        let builder = self.builder;
        let now = jiff::Timestamp::now();
        for (bc, name, registered) in sorted(&builder.event_types) {
            self.event_type(bc, name, registered, now).await;
        }
        for (bc, name, registered) in sorted(&builder.command_types) {
            self.command_type(bc, name, registered).await;
        }
        for (bc, name, registered) in sorted(&builder.projections) {
            self.projection(bc, name, registered).await;
        }
        self.blind_tags().await;
        if !options.configuration_failed {
            self.stored_blind_tags().await;
            self.data_keys().await;
        }
        self.command_warnings().await;
    }

    async fn context(&mut self, bc: &str) -> Context {
        if self.nothing_stored {
            return Context::New;
        }
        if let Some(stored) = self.contexts.get(bc) {
            return match stored {
                Some(stored) => Context::Stored(stored.clone()),
                None => Context::New,
            };
        }
        match skilj_core::db::get_bounded_context(self.pool, bc).await {
            Ok(stored) => {
                self.contexts.insert(bc.to_string(), stored.clone());
                match stored {
                    Some(stored) => Context::Stored(stored),
                    None => Context::New,
                }
            }
            Err(err) => {
                if unreadable_before_upgrade(&err) {
                    self.findings.push(
                        Finding::info(
                            "not_checked",
                            format!(
                                "bounded context {bc} can't be read until startup upgrades the \
                                 database: its registrations were not compared"
                            ),
                        )
                        .in_context(bc),
                    );
                } else {
                    self.findings
                        .database_error(&format!("could not read bounded context {bc}"), &err);
                }
                Context::Unreadable
            }
        }
    }

    /// Reports `kind` `name` as skipped when the reconciliation role has no
    /// active, unscoped Admin grant on `bc` (or `bc` doesn't exist).
    async fn check_grant(&mut self, bc: &str, kind: &str, name: &str, stored: bool) {
        let Some(role_id) = self.role_id.clone() else {
            return;
        };
        let administered = match self.administered.get(bc) {
            Some(administered) => *administered,
            None => {
                let administered = if !stored {
                    false
                } else {
                    match crate::active_admin_mapping(self.pool, &role_id, bc).await {
                        Ok(mapping) => mapping.is_some(),
                        Err(err) if unreadable_before_upgrade(&err) => {
                            self.findings.push(
                                Finding::info(
                                    "not_checked",
                                    format!(
                                        "grants on bounded context {bc} not checked: they can't \
                                         be read until startup upgrades the database"
                                    ),
                                )
                                .in_context(bc),
                            );
                            // Unknown: no skip is reported.
                            true
                        }
                        Err(err) => {
                            self.findings.database_error(
                                &format!("could not read the grants on {bc}"),
                                &err,
                            );
                            return;
                        }
                    }
                };
                self.administered.insert(bc.to_string(), administered);
                administered
            }
        };
        if !administered {
            self.findings.push(
                Finding::error(
                    "skipped_no_access",
                    format!(
                        "the reconciliation role has no active, unscoped Admin grant on bounded \
                         context {bc}{}: startup skips {} {name}",
                        if stored {
                            ""
                        } else {
                            ", which doesn't exist yet"
                        },
                        label(kind)
                    ),
                )
                .at(bc, kind, name),
            );
        }
    }

    /// §104: whether this application's version is older than the one
    /// that registered `name`.
    async fn older_than_stored(&mut self, bc: &str, table: RegistrationTable, name: &str) -> bool {
        let Some(ours) = self.builder.application_version else {
            return false;
        };
        let ours = i64::try_from(ours).unwrap_or(i64::MAX);
        match skilj_core::db::registration_version(self.pool, bc, table, name).await {
            Ok(stored) => stored.is_some_and(|stored| ours < stored),
            Err(err) if unreadable_before_upgrade(&err) => false,
            Err(err) => {
                self.findings
                    .database_error(&format!("could not read {name}'s version in {bc}"), &err);
                false
            }
        }
    }

    fn kept_newer(&mut self, bc: &str, kind: &str, name: &str) {
        self.findings.push(
            Finding::info(
                "registration_kept_newer",
                format!(
                    "{} {name} in bounded context {bc} was registered by a newer version of the \
                     application; startup keeps the stored registration",
                    label(kind)
                ),
            )
            .at(bc, kind, name),
        );
    }

    fn archived(&mut self, bc: &str, kind: &str, name: &str) {
        let error: skilj_core::Error =
            skilj_core::event_store::Error::BoundedContextArchived.into();
        self.findings.push(
            Finding::new(
                Severity::Error,
                error.code(),
                format!("{} {name} in bounded context {bc}: {error}", label(kind)),
            )
            .at(bc, kind, name),
        );
    }

    /// The blind tag keys of `bc`: stored, plus the ones this application
    /// declares there, which startup registers before the types.
    async fn blind_keys(&mut self, bc: &str, stored: bool) -> Option<Vec<String>> {
        if !self.blind_keys.contains_key(bc) {
            let mut keys = if stored {
                match skilj_core::db::stored_blind_tag_keys(self.pool, bc).await {
                    Ok(keys) => keys,
                    Err(err) => {
                        self.findings.database_error(
                            &format!("could not read the blind tags of {bc}"),
                            &err,
                        );
                        return None;
                    }
                }
            } else {
                Vec::new()
            };
            for (declaring, key) in self.builder.blind_tags.keys() {
                if declaring == bc && !keys.contains(key) {
                    keys.push(key.clone());
                }
            }
            self.blind_keys.insert(bc.to_string(), keys);
        }
        self.blind_keys.get(bc).cloned()
    }

    async fn check_blind_mappings(
        &mut self,
        bc: &str,
        kind: &str,
        name: &str,
        tag_mappings: &[skilj_core::shared::TagMapping],
        stored: bool,
    ) {
        let Some(keys) = self.blind_keys(bc, stored).await else {
            return;
        };
        let mut mismatched = skilj_core::db::blind_mapping_mismatches(tag_mappings, &keys);
        // A key the declarations alone show mismatched is reported once.
        mismatched.retain(|key| {
            !self.findings.list.iter().any(|f| {
                f.code == "blind_tag_mismatch"
                    && f.bounded_context.as_deref() == Some(bc)
                    && f.kind.as_deref() == Some(kind)
                    && f.name.as_deref() == Some(name)
                    && f.fields.contains(key)
            })
        });
        if !mismatched.is_empty() {
            let error: skilj_core::Error = skilj_core::event_store::Error::BlindTagMismatch.into();
            self.findings.push(
                Finding::new(
                    Severity::Error,
                    error.code(),
                    format!(
                        "{} {name} in bounded context {bc}: {error}: each key is blind exactly \
                         when the bounded context has a blind tag for it",
                        label(kind)
                    ),
                )
                .at(bc, kind, name)
                .with_fields(mismatched),
            );
        }
    }

    async fn event_type(
        &mut self,
        bc: &str,
        name: &str,
        registered: &RegisteredEventType,
        now: jiff::Timestamp,
    ) {
        let (context, stored_context) = match self.context(bc).await {
            Context::Stored(context) => (context, true),
            Context::New => (new_bounded_context(bc), false),
            Context::Unreadable => return,
        };
        self.check_grant(bc, "event_type", name, stored_context)
            .await;
        let existing = if stored_context {
            match skilj_core::db::get_event_type(self.pool, bc, name).await {
                Ok(existing) => existing,
                // A bounded context from an older release: the stored
                // registration as startup's upgrade will leave it, checked
                // as any other (docs/architecture.md §159, CODEX-11).
                Err(err) if unreadable_before_upgrade(&err) => {
                    match skilj_core::db::get_event_type_before_upgrade(self.pool, &context, name)
                        .await
                    {
                        Ok(existing) => existing,
                        Err(err) => {
                            self.findings.database_error(
                                &format!("could not read event type {name} in {bc}"),
                                &err,
                            );
                            return;
                        }
                    }
                }
                Err(err) => {
                    self.findings
                        .database_error(&format!("could not read event type {name} in {bc}"), &err);
                    return;
                }
            }
        } else {
            None
        };
        let older = existing.is_some()
            && self
                .older_than_stored(bc, RegistrationTable::EventTypes, name)
                .await;
        match decide_event_type(
            &admin_mapping(&context),
            &context,
            name,
            registered,
            existing.as_ref(),
            older,
            now,
        ) {
            TypeDecision::KeptNewer { .. } => self.kept_newer(bc, "event_type", name),
            TypeDecision::Register { registration, .. } => {
                self.check_blind_mappings(
                    bc,
                    "event_type",
                    name,
                    &registration.event_type().tag_mappings,
                    stored_context,
                )
                .await
            }
            TypeDecision::Refused { error, effective } => {
                let archived = error.code() == "bounded_context_archived";
                if archived {
                    self.archived(bc, "event_type", name);
                }
                let problems = skilj_core::event_store::event_type_declaration_problems(
                    &effective,
                    existing.as_ref(),
                );
                if problems.is_empty() && !archived {
                    self.findings.push(Finding::of(Severity::Error, &error).at(
                        bc,
                        "event_type",
                        name,
                    ));
                }
                for problem in problems {
                    self.findings
                        .push(problem_finding(problem, bc, "event_type", name));
                }
            }
        }
    }

    async fn command_type(&mut self, bc: &str, name: &str, registered: &RegisteredCommandType) {
        let (context, stored_context) = match self.context(bc).await {
            Context::Stored(context) => (context, true),
            Context::New => (new_bounded_context(bc), false),
            Context::Unreadable => return,
        };
        self.check_grant(bc, "command_type", name, stored_context)
            .await;
        let existing = if stored_context {
            match skilj_core::db::get_command_type(self.pool, bc, name).await {
                Ok(existing) => existing,
                // A bounded context from an older release: the stored
                // registration as startup's upgrade will leave it, checked
                // as any other (docs/architecture.md §159, CODEX-11).
                Err(err) if unreadable_before_upgrade(&err) => {
                    match skilj_core::db::get_command_type_before_upgrade(self.pool, &context, name)
                        .await
                    {
                        Ok(existing) => existing,
                        Err(err) => {
                            self.findings.database_error(
                                &format!("could not read command type {name} in {bc}"),
                                &err,
                            );
                            return;
                        }
                    }
                }
                Err(err) => {
                    self.findings.database_error(
                        &format!("could not read command type {name} in {bc}"),
                        &err,
                    );
                    return;
                }
            }
        } else {
            None
        };
        let older = existing.is_some()
            && self
                .older_than_stored(bc, RegistrationTable::CommandTypes, name)
                .await;
        match decide_command_type(
            &admin_mapping(&context),
            &context,
            name,
            registered,
            existing.as_ref(),
            older,
        ) {
            TypeDecision::KeptNewer { .. } => self.kept_newer(bc, "command_type", name),
            TypeDecision::Register { registration, .. } => {
                self.check_blind_mappings(
                    bc,
                    "command_type",
                    name,
                    &registration.command_type().tag_mappings,
                    stored_context,
                )
                .await
            }
            TypeDecision::Refused { error, effective } => {
                let archived = error.code() == "bounded_context_archived";
                if archived {
                    self.archived(bc, "command_type", name);
                }
                let problems = skilj_core::event_store::command_type_declaration_problems(
                    &effective,
                    existing.as_ref(),
                );
                if problems.is_empty() && !archived {
                    self.findings.push(Finding::of(Severity::Error, &error).at(
                        bc,
                        "command_type",
                        name,
                    ));
                }
                for problem in problems {
                    self.findings
                        .push(problem_finding(problem, bc, "command_type", name));
                }
            }
        }
    }

    async fn projection(&mut self, bc: &str, name: &str, registered: &RegisteredProjection) {
        let (context, stored_context) = match self.context(bc).await {
            Context::Stored(context) => (context, true),
            Context::New => (new_bounded_context(bc), false),
            Context::Unreadable => return,
        };
        self.check_grant(bc, "projection", name, stored_context)
            .await;
        // The event types it consumes: declared here, or stored.
        for consumed in &registered.consumed_event_types {
            if self
                .builder
                .event_types
                .contains_key(&(bc.to_string(), consumed.to_string()))
            {
                continue;
            }
            let stored = if stored_context {
                match skilj_core::db::registration_schema(
                    self.pool,
                    bc,
                    RegistrationTable::EventTypes,
                    consumed,
                )
                .await
                {
                    Ok(stored) => stored.is_some(),
                    Err(err) => {
                        self.findings.database_error(
                            &format!("could not read event type {consumed} in {bc}"),
                            &err,
                        );
                        continue;
                    }
                }
            } else {
                false
            };
            if !stored {
                self.findings.push(
                    Finding::error(
                        "skipped_no_access",
                        format!(
                            "projection {name} consumes event type {consumed}, which is neither \
                             declared by this application nor stored in bounded context {bc}: \
                             startup skips the projection"
                        ),
                    )
                    .at(bc, "projection", name)
                    .with_fields(vec![consumed.to_string()]),
                );
            }
        }
        let existing_schema = if stored_context {
            match skilj_core::db::get_projection(self.pool, bc, name).await {
                Ok(existing) => existing.map(|p| p.schema),
                Err(err) if unreadable_before_upgrade(&err) => {
                    match skilj_core::db::registration_schema(
                        self.pool,
                        bc,
                        RegistrationTable::Projections,
                        name,
                    )
                    .await
                    {
                        Ok(stored) => {
                            self.findings.push(
                                Finding::info(
                                    "not_checked",
                                    format!(
                                        "bounded context {bc}'s schema predates columns this \
                                         release reads: only the state schema of projection \
                                         {name} was compared"
                                    ),
                                )
                                .at(bc, "projection", name),
                            );
                            stored.map(|(schema, _)| schema)
                        }
                        Err(err) => {
                            self.findings.database_error(
                                &format!("could not read projection {name} in {bc}"),
                                &err,
                            );
                            return;
                        }
                    }
                }
                Err(err) => {
                    self.findings
                        .database_error(&format!("could not read projection {name} in {bc}"), &err);
                    return;
                }
            }
        } else {
            None
        };
        // §104, then the archived bounded context, then the projection's
        // other problems, as startup meets them; §103 only when what is
        // left is a narrowing the stored schema evolves from.
        if existing_schema.is_some()
            && self
                .older_than_stored(bc, RegistrationTable::Projections, name)
                .await
        {
            self.kept_newer(bc, "projection", name);
            return;
        }
        let archived = context.status != skilj_core::event_store::BoundedContextStatus::Active;
        if archived {
            self.archived(bc, "projection", name);
        }
        let problems = projection_problems(registered, existing_schema.as_deref());
        if !archived
            && !problems.is_empty()
            && problems
                .iter()
                .all(|p| crate::is_older_than_stored_rejection(&p.error))
            && crate::projection_is_older_than_stored(
                &problems[0].error,
                &registered.schema,
                existing_schema.as_deref(),
            )
        {
            self.kept_newer(bc, "projection", name);
            return;
        }
        for problem in problems {
            self.findings
                .push(problem_finding(problem, bc, "projection", name));
        }
    }

    /// Blind tags not stored yet, which startup registers: refused when a
    /// type maps the key in the clear; and skipped without a grant.
    async fn blind_tags(&mut self) {
        let builder = self.builder;
        let mut declared: Vec<_> = builder.blind_tags.keys().collect();
        declared.sort();
        for (bc, tag_key) in declared {
            let stored_context = match self.context(bc).await {
                Context::Stored(_) => true,
                Context::New => false,
                Context::Unreadable => continue,
            };
            self.check_grant(bc, "blind_tag", tag_key, stored_context)
                .await;
            if !stored_context {
                continue;
            }
            let stored = match skilj_core::db::stored_blind_tag_keys(self.pool, bc).await {
                Ok(stored) => stored,
                Err(err) => {
                    self.findings
                        .database_error(&format!("could not read the blind tags of {bc}"), &err);
                    continue;
                }
            };
            if stored.contains(tag_key) {
                continue;
            }
            match skilj_core::db::tag_key_mapped_in_the_clear(self.pool, bc, tag_key).await {
                Ok(false) => {}
                Ok(true) => {
                    let error: skilj_core::Error =
                        skilj_core::event_store::Error::BlindTagKeyInUse(tag_key.clone()).into();
                    self.findings.push(
                        Finding::of(Severity::Error, &error)
                            .at(bc, "blind_tag", tag_key)
                            .with_fields(vec![tag_key.clone()]),
                    );
                }
                Err(err) if unreadable_before_upgrade(&err) => {}
                Err(err) => self
                    .findings
                    .database_error(&format!("could not read the tag mappings of {bc}"), &err),
            }
        }
    }

    /// The stored blind tags against the blind-index key, every problem,
    /// and the rotations a missing grant would skip.
    async fn stored_blind_tags(&mut self) {
        let builder = self.builder;
        if self.nothing_stored || builder.blind_tags.is_empty() {
            return;
        }
        let template_cache = skilj_core::template_cache::TemplateCache::new();
        if let Err(err) = template_cache.refresh(self.pool).await {
            if unreadable_before_upgrade(&err) {
                self.findings.push(Finding::info(
                    "not_checked",
                    "the stored blind tags can't be read until startup upgrades the database",
                ));
            } else {
                self.findings
                    .database_error("could not read the bounded contexts' templates", &err);
            }
            return;
        }
        let blind_index = match &builder.blind_index_key {
            Some(key) => skilj_core::blind::BlindIndex::new(
                key.clone(),
                builder
                    .blind_tags
                    .iter()
                    .map(|((bc, tag_key), b)| (bc.clone(), tag_key.clone(), b.normalize)),
            )
            .with_previous_keys(builder.previous_blind_index_keys.iter().cloned())
            .with_templates(template_cache.clone()),
            None => skilj_core::blind::BlindIndex::default(),
        };
        let checked = match crate::stored_blind_tag_problems(
            self.pool,
            &builder.blind_tags,
            &blind_index,
            &template_cache,
            false,
        )
        .await
        {
            Ok(checked) => checked,
            Err(err) if unreadable_before_upgrade(&err) => {
                self.findings.push(Finding::info(
                    "not_checked",
                    "the stored blind tags can't be read until startup upgrades the database",
                ));
                return;
            }
            Err(err) => {
                self.findings
                    .database_error("could not read the stored blind tags", &err);
                return;
            }
        };
        for problem in checked.problems {
            self.findings.push(
                Finding::of(Severity::Error, &problem.error)
                    .at(&problem.bounded_context, "blind_tag", &problem.tag_key)
                    .with_fields(vec![problem.tag_key.clone()]),
            );
        }
        let Some(role_id) = self.role_id.clone() else {
            return;
        };
        for rotation in checked.pending {
            let mut administers = false;
            for bc in [&rotation.bounded_context, &rotation.declaring] {
                match crate::resolve_bounded_context_and_admin_mapping(self.pool, &role_id, bc)
                    .await
                {
                    Ok(found) => administers |= found.is_some(),
                    Err(err) => {
                        if unreadable_before_upgrade(&err) {
                            self.findings.push(
                                Finding::info(
                                    "not_checked",
                                    format!(
                                        "grants on bounded context {bc} not checked: they can't \
                                         be read until startup upgrades the database"
                                    ),
                                )
                                .in_context(bc),
                            );
                        } else {
                            self.findings.database_error(
                                &format!("could not read the grants on {bc}"),
                                &err,
                            );
                        }
                        administers = true;
                    }
                }
            }
            if !administers {
                self.findings.push(
                    Finding::error(
                        "skipped_no_access",
                        format!(
                            "blind tag {} in bounded context {} is behind the current \
                             blind-index key, and the reconciliation role administers neither \
                             it nor its template: startup skips its rotation",
                            rotation.tag_key, rotation.bounded_context
                        ),
                    )
                    .at(
                        &rotation.bounded_context,
                        "blind_tag",
                        &rotation.tag_key,
                    ),
                );
            }
        }
    }

    /// The stored data keys against the key provider, every bounded
    /// context that fails.
    async fn data_keys(&mut self) {
        let builder = self.builder;
        if self.nothing_stored {
            return;
        }
        let Some(key_service) = &builder.key_service else {
            return;
        };
        let key_service = match &builder.legacy_encryption_master_key {
            Some(legacy) => key_service.clone().with_legacy_master_key(legacy.clone()),
            None => key_service.clone(),
        };
        match crate::data_key_problems(self.pool, &key_service, false).await {
            Ok(problems) => {
                for (bc, error) in problems {
                    if unreadable_before_upgrade(&error) {
                        self.findings.push(
                            Finding::info(
                                "not_checked",
                                format!(
                                    "the stored data keys of bounded context {bc} can't be read \
                                     until startup upgrades its schema"
                                ),
                            )
                            .in_context(&bc),
                        );
                    } else {
                        self.findings
                            .push(Finding::of(Severity::Error, &error).in_context(&bc));
                    }
                }
            }
            Err(err) if unreadable_before_upgrade(&err) => self.findings.push(Finding::info(
                "not_checked",
                "the stored data keys can't be read until startup upgrades the database",
            )),
            Err(err) => self
                .findings
                .database_error("could not check the stored data keys", &err),
        }
    }

    /// The tag keys the stored event types of each bounded context with a
    /// command type map, for the warnings about what a command reads
    /// (docs/architecture.md §259): `None` where they can't be read, so no
    /// key is reported as unmatched there.
    async fn command_warnings(&mut self) {
        let builder = self.builder;
        let mut stored: BTreeMap<String, Option<BTreeSet<String>>> = BTreeMap::new();
        for (bc, _, _) in sorted(&builder.command_types) {
            if stored.contains_key(bc) || self.nothing_stored {
                continue;
            }
            match self.context(bc).await {
                Context::Stored(_) => {}
                Context::New => continue,
                // Reported already; nothing stored was read (CODE-15).
                Context::Unreadable => {
                    stored.insert(bc.clone(), None);
                    continue;
                }
            }
            let keys =
                match skilj_core::db::list_event_types_for_bounded_context(self.pool, bc).await {
                    Ok(types) => Some(
                        types
                            .into_iter()
                            .flat_map(|t| t.tag_mappings.into_iter().map(|m| m.key))
                            .collect(),
                    ),
                    Err(err) => {
                        if unreadable_before_upgrade(&err) {
                            self.findings.push(
                                Finding::info(
                                    "not_checked",
                                    format!(
                                        "the tag keys the event types of bounded context {bc} \
                                         map can't be read until startup upgrades its schema: \
                                         its command types' tag keys were not compared with them"
                                    ),
                                )
                                .in_context(bc),
                            );
                        } else {
                            self.findings.database_error(
                                &format!("could not read the event types of {bc}"),
                                &err,
                            );
                        }
                        None
                    }
                };
            stored.insert(bc.clone(), keys);
        }
        for (bc, keys) in stored {
            self.stored_tag_keys.insert(bc, keys);
        }
    }
}

/// The warnings about what a command reads: none at all, or a tag key no
/// event type of its bounded context maps (`stored` adds the event types'
/// keys stored in the database; `None` where they couldn't be read, and no
/// key is unmatched there).
fn command_warnings(
    builder: &SkiljBuilder,
    stored: &HashMap<String, Option<BTreeSet<String>>>,
    findings: &mut Findings,
) {
    for (bc, name, registered) in sorted(&builder.command_types) {
        if registered.tag_mappings.is_empty() && registered.consistency_query.is_empty() {
            findings.push(
                Finding::warning(
                    "command_reads_nothing",
                    format!(
                        "command type {name} in bounded context {bc} has no tag mappings and no \
                         consistency query, so decide() always sees no events; declare \
                         consistency_query() with QueryItemMapping::nothing() if that is meant"
                    ),
                )
                .at(bc, "command_type", name),
            );
        }
        let mut unmatched: Vec<String> = Vec::new();
        if matches!(stored.get(bc), Some(None)) {
            continue;
        }
        for mapping in &registered.tag_mappings {
            let declared = builder.event_types.iter().any(|((ebc, _), t)| {
                ebc == bc && t.tag_mappings.iter().any(|m| m.key == mapping.key)
            });
            let in_store = stored.get(bc).is_some_and(|keys| {
                keys.as_ref()
                    .is_some_and(|keys| keys.contains(&mapping.key))
            });
            if !declared && !in_store && !unmatched.contains(&mapping.key) {
                unmatched.push(mapping.key.clone());
            }
        }
        if !unmatched.is_empty() {
            findings.push(
                Finding::warning(
                    "command_tag_unmatched",
                    format!(
                        "command type {name} in bounded context {bc} maps tag keys no event type \
                         of its bounded context maps, so they match no event: {}",
                        unmatched.join(", ")
                    ),
                )
                .at(bc, "command_type", name)
                .with_fields(unmatched),
            );
        }
    }
}

/// The embedded preflight report's refusals, unknowns and verdict as
/// findings, where no finding says it already.
fn embed_preflight(
    report: &skilj_core::preflight::PreflightReport,
    schema_changes: SchemaChanges,
    findings: &mut Findings,
) {
    for refusal in &report.refusals {
        if !findings.has_code(&refusal.code) {
            findings.push(Finding::forwarded(
                Severity::Error,
                &refusal.code,
                format!("preflight: {}", refusal.detail),
            ));
        }
    }
    for unknown in &report.unknown {
        findings.push(Finding::info(
            "not_checked",
            format!("preflight: {}: {}", unknown.check, unknown.reason),
        ));
    }
    if report.verdict == skilj_core::preflight::Verdict::UpgradeNeeded {
        if schema_changes == SchemaChanges::Refuse {
            findings.push(Finding::error(
                "schema_upgrade_required",
                format!(
                    "the schema needs upgrading and startup is configured not to change it \
                     (SchemaChanges::Refuse): {}",
                    report.summary()
                ),
            ));
        } else {
            findings.push(Finding::info(
                "schema_upgrade_pending",
                format!("startup upgrades the schema: {}", report.summary()),
            ));
        }
    }
}

/// How [`run`] prints its report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    Text,
    Json,
}

const USAGE: &str = "\
usage: doctor [--format text|json] [--local]

Checks whether the application's types will work, before a server starts,
and writes nothing (docs/architecture.md §259 in the skilj repository).

  DATABASE_URL set    checks that database
  --local             starts local mode's existing embedded Postgres, checks
                      its data and stops it again (stop the server first)
  neither             runs only the checks that need no database
  --format json       the report as JSON instead of text

SKILJ_RECONCILIATION_ROLE names the role whose grants to check when the
application configures none. Exits 1 when a finding is an error, 0
otherwise, and 2 for a usage error.";

/// The command-line front end of an application's `doctor` binary
/// (docs/architecture.md §259): `register` adds the application's types to
/// a builder, `configure` its keys and other settings, given a
/// [`Setup`](crate::dev::Setup) that says nothing may be created, and
/// `bounded_contexts` are the ones the server creates and grants its
/// reconciliation role. Reads `DATABASE_URL`, `SKILJ_RECONCILIATION_ROLE`
/// and local mode's `SKILJ_LOCAL_*` settings; takes `--format text|json`,
/// `--local` and `--help`. Writes the report to standard output, and
/// answers 0, 1 when a finding is an error, or 2 for a usage error.
///
/// ```no_run
/// # fn register(b: skilj::SkiljBuilder) -> skilj::SkiljBuilder { b }
/// # fn configure(_: &skilj::dev::Setup, b: skilj::SkiljBuilder)
/// #     -> Result<skilj::SkiljBuilder, Box<dyn std::error::Error>> { Ok(b) }
/// #[tokio::main]
/// async fn main() -> std::process::ExitCode {
///     skilj::doctor::run(std::env::args().skip(1), &["wallet"], register, configure).await
/// }
/// ```
///
/// A configuration that fails is an error finding, `configuration_failed`,
/// and doctor goes on with `register` alone: the checks that need the
/// configuration are reported as not checked, and no preflight runs.
pub async fn run<R, C>(
    args: impl IntoIterator<Item = String>,
    bounded_contexts: &[&str],
    register: R,
    configure: C,
) -> std::process::ExitCode
where
    R: Fn(SkiljBuilder) -> SkiljBuilder,
    C: FnOnce(&crate::dev::Setup, SkiljBuilder) -> Result<SkiljBuilder, Box<dyn std::error::Error>>,
{
    let status = run_with(
        args,
        |name| std::env::var_os(name),
        bounded_contexts,
        register,
        configure,
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    )
    .await;
    std::process::ExitCode::from(status)
}

/// [`run`] with the environment read through `var`, and the report and
/// usage errors written to `out` and `err`: answers the exit status. For
/// tests, and a front end of an application's own.
pub async fn run_with<R, C>(
    args: impl IntoIterator<Item = String>,
    var: impl Fn(&str) -> Option<std::ffi::OsString>,
    bounded_contexts: &[&str],
    register: R,
    configure: C,
    out: &mut dyn std::io::Write,
    err: &mut dyn std::io::Write,
) -> u8
where
    R: Fn(SkiljBuilder) -> SkiljBuilder,
    C: FnOnce(&crate::dev::Setup, SkiljBuilder) -> Result<SkiljBuilder, Box<dyn std::error::Error>>,
{
    let mut format = Format::Text;
    let mut local = false;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let value = match arg.as_str() {
            "-h" | "--help" => {
                let _ = writeln!(out, "{USAGE}");
                return 0;
            }
            "--local" => {
                local = true;
                continue;
            }
            "--format" => args.next(),
            other => match other.strip_prefix("--format=") {
                Some(value) => Some(value.to_string()),
                None => return usage(err, &format!("unknown argument {other}")),
            },
        };
        format = match value.as_deref() {
            Some("text") => Format::Text,
            Some("json") => Format::Json,
            Some(other) => return usage(err, &format!("unknown format {other}")),
            None => return usage(err, "--format needs text or json"),
        };
    }
    let text = |name: &str| var(name).and_then(|value| value.into_string().ok());
    let database_url = text("DATABASE_URL").filter(|url| !url.is_empty());
    if local && database_url.is_some() {
        return usage(
            err,
            "--local checks local mode's data; unset DATABASE_URL, or leave out --local",
        );
    }
    if local && !cfg!(feature = "local") {
        return usage(
            err,
            "--local needs skilj's `local` feature, which this application doesn't enable",
        );
    }

    let mut extra = Vec::new();
    #[cfg_attr(
        not(feature = "local"),
        allow(unused_mut, reason = "only local mode finds a data directory")
    )]
    let mut local_data_dir = None;
    #[cfg(feature = "local")]
    let mut local_postgres: Option<crate::local::LocalPostgres> = None;
    // Ctrl-C or SIGTERM, listened for from the moment local mode's server
    // starts until it is stopped again: an interrupted run stops it too
    // (docs/architecture.md §259). Without that server, nothing listens.
    #[cfg(feature = "local")]
    let interrupt = interrupted();
    #[cfg(feature = "local")]
    tokio::pin!(interrupt);
    #[cfg_attr(
        not(feature = "local"),
        allow(unused_mut, reason = "only local mode starts a database")
    )]
    let mut url = database_url.clone();
    if database_url.is_none() {
        #[cfg(feature = "local")]
        match crate::local::LocalConfig::from_vars(&var) {
            Err(error) => extra.push(Finding::error(
                "local_postgres_failed",
                format!("local mode's settings: {error}"),
            )),
            Ok(config) => {
                local_data_dir = Some(config.data_dir.clone());
                if local {
                    // A task of its own, which an interrupt doesn't cancel
                    // halfway: whatever it started is stopped below.
                    let mut start =
                        tokio::spawn(crate::local::LocalPostgres::start_existing(config.clone()));
                    let (started, interrupted) = tokio::select! {
                        started = &mut start => (started, false),
                        // The start is let finish, so what it started is
                        // stopped; a second interrupt gives up on it.
                        () = &mut interrupt => tokio::select! {
                            started = &mut start => (started, true),
                            () = interrupted() => {
                                let _ = writeln!(
                                    err,
                                    "doctor: interrupted twice while local mode's Postgres was \
                                     starting on {}: it may still be running",
                                    config.data_dir.display()
                                );
                                return 130;
                            }
                        },
                    };
                    let findings_before = extra.len();
                    match started {
                        Err(error) => extra.push(Finding::error(
                            "local_postgres_failed",
                            format!("starting local mode's Postgres failed: {error}"),
                        )),
                        Ok(Ok(Some(postgres))) => {
                            url = Some(postgres.database_url().to_string());
                            local_postgres = Some(postgres);
                        }
                        Ok(Ok(None)) => extra.push(Finding::info(
                            "not_checked",
                            format!(
                                "no local data at {} yet: nothing stored to check (the first \
                                 server start creates it)",
                                config.data_dir.display()
                            ),
                        )),
                        Ok(Err(error @ crate::local::Error::NoDatabase { .. })) => {
                            extra.push(Finding::info(
                                "not_checked",
                                format!("{error}: nothing stored to check"),
                            ))
                        }
                        Ok(Err(error @ crate::local::Error::InUse { .. })) => {
                            extra.push(Finding::error("local_postgres_in_use", error.to_string()))
                        }
                        Ok(Err(error)) => {
                            extra.push(Finding::error("local_postgres_failed", error.to_string()))
                        }
                    }
                    if interrupted {
                        let start_findings = extra.split_off(findings_before);
                        return stop_interrupted(local_postgres, &start_findings, err).await;
                    }
                }
            }
        }
        if url.is_none() && !local {
            extra.push(Finding::info(
                "not_checked",
                "DATABASE_URL is not set: only the checks that need no database ran; with the \
                 server stopped, `--local` checks local mode's data",
            ));
        }
    }

    let setup = crate::dev::Setup::doctor(url.clone(), local_data_dir);
    let mut options = Options::new()
        .bounded_contexts(bounded_contexts.iter().copied())
        .check_database(url.is_some());
    if let Some(role) = text("SKILJ_RECONCILIATION_ROLE").filter(|role| !role.is_empty()) {
        options = options.reconciliation_role(role);
    }
    let url_for_builder = url.clone().unwrap_or_default();
    // The application's own code: a panic in it stops local mode's server
    // before it unwinds on.
    let configured = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        match configure(
            &setup,
            register(crate::Skilj::builder(url_for_builder.clone())),
        ) {
            Ok(builder) => (builder, None),
            Err(error) => (
                register(crate::Skilj::builder(url_for_builder.clone())),
                Some(error.to_string()),
            ),
        }
    }));
    let (builder, configure_error) = match configured {
        Ok(configured) => configured,
        Err(panic) => {
            #[cfg(feature = "local")]
            if let Some(postgres) = local_postgres.take() {
                let _ = postgres.shutdown().await;
            }
            std::panic::resume_unwind(panic)
        }
    };
    if let Some(error) = configure_error {
        extra.push(Finding::error(
            "configuration_failed",
            format!("the application's configure failed: {error}"),
        ));
        options = options.configuration_failed(true);
    }

    #[cfg(feature = "local")]
    let report = {
        let doctor = builder.doctor(&options);
        let report = match &local_postgres {
            Some(_) => tokio::select! {
                report = doctor => report,
                () = &mut interrupt => return stop_interrupted(local_postgres, &[], err).await,
            },
            None => doctor.await,
        };
        if let Some(postgres) = local_postgres {
            // An interrupt while the server stops lets it finish stopping,
            // then answers 130 (CODEX-12).
            let shutdown = postgres.shutdown();
            tokio::pin!(shutdown);
            let mut was_interrupted = false;
            let stopped = loop {
                tokio::select! {
                    biased;
                    () = &mut interrupt, if !was_interrupted => was_interrupted = true,
                    stopped = &mut shutdown => break stopped,
                }
            };
            if !was_interrupted {
                was_interrupted = fired_by_now(interrupt.as_mut()).await;
            }
            if was_interrupted {
                return interrupted_status(Some(stopped), &[], err);
            }
            if let Err(error) = stopped {
                extra.push(Finding::error(
                    "local_postgres_failed",
                    format!("could not stop the local Postgres doctor started: {error}"),
                ));
            }
        }
        report
    };
    #[cfg(not(feature = "local"))]
    let report = builder.doctor(&options).await;

    let mut report = report;
    let mut findings = extra;
    findings.append(&mut report.findings);
    // The application's configure was given the URL, and may quote it.
    redact_findings(&mut findings, &url_for_builder);
    report.findings = findings;
    let _ = match format {
        Format::Text => writeln!(out, "{report}"),
        Format::Json => writeln!(out, "{}", report.to_json()),
    };
    u8::from(report.has_errors())
}

/// Resolves on Ctrl-C, or on SIGTERM where there is one; never when
/// neither can be listened for.
#[cfg(feature = "local")]
async fn interrupted() {
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut terminate) => {
                terminate.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

/// Whether `event`, which the runtime's I/O driver makes ready (such as
/// [`interrupted`]), has fired by now, counting what the operating system
/// delivered while this thread didn't yield: the embedded server's stop
/// runs `pg_ctl` without yielding, so a signal during it reaches tokio's
/// signal pipe but no listener until the driver reads that pipe (CODEX-12).
/// A poll after a yield depends on whether the runtime turns its driver
/// first, which tokio doesn't promise. A timer fires only in a turn of the
/// driver, after that turn has read its I/O and signals; turns don't
/// overlap, and a timer started after the first one fired can't fire in
/// the turn that fired the first. So once two timers in a row have fired,
/// `event` polled first each time, a turn begun after this was called has
/// read whatever came before the call.
#[cfg(feature = "local")]
async fn fired_by_now(
    mut event: std::pin::Pin<&mut impl std::future::Future<Output = ()>>,
) -> bool {
    for _ in 0..2 {
        tokio::select! {
            biased;
            () = &mut event => return true,
            () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
        }
    }
    false
}

/// An interrupted run: stops the local Postgres it started, says so (or
/// why it couldn't), and answers 130.
#[cfg(feature = "local")]
async fn stop_interrupted(
    postgres: Option<crate::local::LocalPostgres>,
    notes: &[Finding],
    err: &mut dyn std::io::Write,
) -> u8 {
    let stopped = match postgres {
        None => None,
        Some(postgres) => Some(postgres.shutdown().await),
    };
    interrupted_status(stopped, notes, err)
}

/// Says that the run was interrupted, whether the local Postgres it started
/// was `stopped`, and `notes`, what starting it reported (CODE-16); answers
/// 130.
#[cfg(feature = "local")]
fn interrupted_status(
    stopped: Option<Result<(), crate::local::Error>>,
    notes: &[Finding],
    err: &mut dyn std::io::Write,
) -> u8 {
    let stopped = match stopped {
        None => String::new(),
        Some(Ok(())) => "; the local Postgres it started was stopped".to_string(),
        Some(Err(error)) => format!("; could not stop the local Postgres it started: {error}"),
    };
    let _ = writeln!(err, "doctor: interrupted{stopped}");
    for note in notes {
        let _ = writeln!(err, "{note}");
    }
    130
}

fn usage(err: &mut dyn std::io::Write, problem: &str) -> u8 {
    let _ = writeln!(err, "doctor: {problem}\n\n{USAGE}");
    2
}

#[cfg(test)]
mod tests {
    use super::*;

    /// CODEX-12: what the operating system delivered while no thread
    /// turned the runtime's driver - as a signal during the embedded
    /// server's `pg_ctl stop` - counts, though the task is polled again
    /// before any thread turns it. Here the runtime's one worker is kept
    /// busy, and `block_on`'s thread never turns the driver.
    #[cfg(all(feature = "local", unix))]
    #[test]
    fn what_came_while_the_driver_was_not_turned_is_seen() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (sender, receiver) = tokio::net::UnixStream::pair().unwrap();
            let delivered = async {
                let _ = receiver.readable().await;
            };
            tokio::pin!(delivered);
            // Polled once before, as `interrupted` is before the stop.
            assert!(futures_util::FutureExt::now_or_never(&mut delivered).is_none());
            let (busy_tx, busy_rx) = std::sync::mpsc::channel();
            let busy = tokio::spawn(async move {
                busy_tx.send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(300));
            });
            busy_rx.recv().unwrap();
            assert_eq!(sender.try_write(b"x").unwrap(), 1);
            assert!(fired_by_now(delivered.as_mut()).await);
            busy.await.unwrap();
        });
    }

    /// CODE-16: an interrupted run says what starting local mode's
    /// Postgres reported, not only that it was interrupted.
    #[cfg(feature = "local")]
    #[test]
    fn an_interrupted_start_says_what_the_start_reported() {
        let mut err = Vec::new();
        let notes = [Finding::error(
            "local_postgres_in_use",
            "a server is already running on this data directory",
        )];
        assert_eq!(interrupted_status(None, &notes, &mut err), 130);
        let err = String::from_utf8(err).unwrap();
        assert!(err.starts_with("doctor: interrupted\n"), "{err}");
        assert!(
            err.contains("error[local_postgres_in_use]: a server is already running"),
            "{err}"
        );
    }

    /// CODEX-5: a password parameter is found by its name as SQLx decodes
    /// it, and redacted in every spelling, as written whatever its length.
    #[test]
    fn a_password_parameter_is_found_by_its_decoded_name() {
        let secrets = url_secrets("postgres://u@h/d?sslmode=disable&p%61ss%77ord=a%2Bb+c&x=1");
        assert!(secrets.passwords.contains(&"a%2Bb+c".to_string()));
        assert!(secrets.passwords.contains(&"a+b c".to_string()));
        assert_eq!(
            secrets.parameters,
            [(
                "p%61ss%77ord=a%2Bb+c".to_string(),
                "p%61ss%77ord=***".to_string()
            )]
        );
        let mut findings = [Finding::error(
            "configuration_failed",
            "cannot reach postgres://u@h/d?sslmode=disable&p%61ss%77ord=a%2Bb+c&x=1 (a+b c)",
        )];
        redact_findings(&mut findings, "postgres://u@h/d?p%61ss%77ord=a%2Bb+c");
        assert!(
            !findings[0].message.contains("a%2Bb"),
            "{}",
            findings[0].message
        );
        // Short: redacted where it stands in the URL only.
        assert!(findings[0].message.contains("p%61ss%77ord=***"));
        // A name that only looks like it is no password.
        assert!(url_secrets("postgres://u@h/d?pass+word=x")
            .parameters
            .is_empty());
    }
}
