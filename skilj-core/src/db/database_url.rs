//! Keeping a database URL's password out of messages (docs/architecture.md
//! §259's CODEX-5, §262): doctor's findings and every result, error and log
//! line of the MCP servers go through [`redact_database_password`].

/// `message` without the password of `database_url`, wherever the database
/// client reads one: the user information, and every query parameter whose
/// name SQLx decodes to `password`, as written and decoded
/// (docs/architecture.md §259, CODEX-5). A password parameter as written is
/// replaced whatever its length; a password elsewhere where it stands in a
/// URL, and anywhere once it is at least eight characters long, so it isn't
/// part of an ordinary word.
///
/// ```
/// let url = "postgres://app:s3cret-pass@localhost/app";
/// let message = format!("cannot connect to {url}");
/// assert_eq!(
///     skilj_core::db::redact_database_password(&message, url),
///     "cannot connect to postgres://app:***@localhost/app"
/// );
/// ```
pub fn redact_database_password(message: &str, database_url: &str) -> String {
    let secrets = url_secrets(database_url);
    let mut message = message.to_string();
    for (written, replacement) in &secrets.parameters {
        message = message.replace(written, replacement);
    }
    for password in &secrets.passwords {
        message = redact(&message, password);
    }
    message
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

#[cfg(test)]
mod tests {
    use super::*;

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
        let message = redact_database_password(
            "cannot reach postgres://u@h/d?sslmode=disable&p%61ss%77ord=a%2Bb+c&x=1 (a+b c)",
            "postgres://u@h/d?p%61ss%77ord=a%2Bb+c",
        );
        assert!(!message.contains("a%2Bb"), "{message}");
        // Short: redacted where it stands in the URL only.
        assert!(message.contains("p%61ss%77ord=***"), "{message}");
        // A name that only looks like it is no password.
        assert!(url_secrets("postgres://u@h/d?pass+word=x")
            .parameters
            .is_empty());
    }

    /// The user information's password, as written and percent-decoded.
    #[test]
    fn the_user_information_password_is_redacted_as_written_and_decoded() {
        let url = "postgres://app:p%40ss-word-long@127.0.0.1:5432/app";
        let message = redact_database_password(
            &format!("connecting to {url} failed; password p@ss-word-long refused"),
            url,
        );
        assert!(!message.contains("p%40ss-word-long"), "{message}");
        assert!(!message.contains("p@ss-word-long"), "{message}");
        assert!(
            message.contains("postgres://app:***@127.0.0.1"),
            "{message}"
        );
        // Nothing to redact without a password.
        assert_eq!(
            redact_database_password("plain message", "postgres://app@h/d"),
            "plain message"
        );
    }
}
