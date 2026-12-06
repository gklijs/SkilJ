//! The markers skilj-inspector's event list shows next to an event, and the
//! MCP tools give with each event they return (docs/architecture.md §236,
//! §239, §262).

/// What is shown next to an event whose payload references blobs
/// (docs/architecture.md §239). The bytes are the REST route's to serve,
/// under its access checks; the inspector and the MCP tools read metadata
/// only.
pub fn blob_marker(payload: &str) -> String {
    match blob_count(payload) {
        0 => String::new(),
        1 => " [1 blob]".to_string(),
        count => format!(" [{count} blobs]"),
    }
}

/// How many blobs `payload` references.
pub fn blob_count(payload: &str) -> usize {
    skilj_core::blob::find_blob_refs(payload).map_or(0, |found| found.len())
}

/// What is shown next to an event something was said about: a retraction
/// ends a doubt, so never both.
pub fn stance_marker(stance: &skilj_core::retraction::EventStance) -> String {
    match (stance.retracted_by, stance.doubted_by) {
        (Some(retraction), _) => format!(" [retracted by #{retraction}]"),
        (None, Some(doubt)) => format!(" [in doubt by #{doubt}]"),
        (None, None) => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use skilj_core::retraction::EventStance;

    #[test]
    fn the_marker_says_what_was_said() {
        let mut stance = EventStance::default();
        assert_eq!(blob_marker(r#"{"a":1}"#), "");
        assert_eq!(
            blob_marker(r#"{"a":{"$blob":"x"},"b":{"$blob":"y"}}"#),
            " [2 blobs]"
        );
        assert_eq!(stance_marker(&stance), "");
        stance.doubted_by = Some(8);
        assert_eq!(stance_marker(&stance), " [in doubt by #8]");
        stance.retracted_by = Some(9);
        assert_eq!(stance_marker(&stance), " [retracted by #9]");
    }
}
