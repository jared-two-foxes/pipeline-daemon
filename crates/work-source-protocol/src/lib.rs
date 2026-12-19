//! Shared source identity and requirements validation. No provider I/O.
use anyhow::{bail, ensure, Result};
use serde::{Deserialize, Serialize};

pub const DEFAULT_SOURCE: &str = "linear";
pub const MAX_REQUIREMENTS_BYTES: u64 = 64 * 1024;

/// Immutable, validated text. Apply the same bounds when decoding a saved request.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct Requirements(String);

impl std::fmt::Debug for Requirements {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Requirements(<redacted>)")
    }
}

impl TryFrom<String> for Requirements {
    type Error = &'static str;
    fn try_from(text: String) -> Result<Self, Self::Error> {
        if text.trim().is_empty()
            || text.len() as u64 > MAX_REQUIREMENTS_BYTES
            || text.contains('\0')
        {
            return Err("Requirements must be nonempty text of at most 64 KiB without NUL bytes");
        }
        Ok(Self(text))
    }
}

impl Requirements {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Linear,
    Text,
}

pub fn lookup(name: &str) -> Result<Source> {
    match name {
        "linear" => Ok(Source::Linear),
        "text" => Ok(Source::Text),
        _ => bail!("Unknown work source {name:?}. Use linear or text"),
    }
}

impl Source {
    pub fn validate_reference(self, reference: &str) -> Result<()> {
        match self {
            Self::Linear => validate_linear(reference),
            Self::Text => validate_text(reference),
        }
    }
}

fn validate_linear(reference: &str) -> Result<()> {
    let Some((team, number)) = reference.split_once('-') else {
        bail!("Expected Linear ID such as SA-123");
    };
    ensure!(
        team.starts_with(|c: char| c.is_ascii_uppercase())
            && team
                .bytes()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            && !number.is_empty()
            && number.bytes().all(|c| c.is_ascii_digit()),
        "Invalid Linear ID"
    );
    Ok(())
}

fn validate_text(reference: &str) -> Result<()> {
    ensure!(
        (1..=64).contains(&reference.len())
            && !reference.starts_with('-')
            && reference
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-' || c == b'_'),
        "Text references use 1–64 lowercase letters, digits, hyphens, or underscores"
    );
    // Branch and directory names are case-insensitive for the worker, so a text reference
    // must not alias a Linear ID.
    ensure!(
        Source::Linear
            .validate_reference(&reference.to_ascii_uppercase())
            .is_err(),
        "Text references must not look like Linear IDs"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use Source::*;

    #[test]
    fn linear_references_keep_the_team_number_format() {
        assert!(Linear.validate_reference("SA-123").is_ok());
        assert!(Linear.validate_reference("sa-123").is_err());
        assert!(Linear.validate_reference("SA-").is_err());
    }

    #[test]
    fn text_references_are_branch_safe() {
        assert!(Text.validate_reference("release-notes_2").is_ok());
        assert!(Text.validate_reference("Cache-Spec").is_err());
        assert!(Text.validate_reference("../etc").is_err());
        assert!(Text.validate_reference("has space").is_err());
        assert!(Text.validate_reference("-flag").is_err());
        assert!(Text.validate_reference(&"x".repeat(65)).is_err());
    }

    #[test]
    fn text_references_do_not_alias_linear_ids() {
        assert!(Text.validate_reference("SA-123").is_err());
        assert!(Text.validate_reference("sa-123").is_err());
    }

    #[test]
    fn unknown_sources_are_rejected() {
        assert!(lookup("jira").is_err());
        assert_eq!(lookup("linear").unwrap(), Linear);
    }

    #[test]
    fn saved_and_wire_requirements_have_the_same_bounds() {
        for bad in ["  ", "a\0b", &"a".repeat(65537)] {
            assert!(serde_json::from_value::<Requirements>(serde_json::json!(bad)).is_err());
        }
        let text = "a".repeat(65536);
        let valid = serde_json::from_value::<Requirements>(serde_json::json!(text)).unwrap();
        assert_eq!(valid.as_str(), text);
        assert!(!format!("{valid:?}").contains(&text));
    }
}
