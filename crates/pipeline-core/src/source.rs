//! Work sources: where a unit of work comes from.
//!
//! A source validates references to its units of work, names the credentials it needs, and can
//! supply the requirements text the worker reads. Linear is the built-in tracker. The text
//! source reads a requirements file for a reference from a local directory, which covers
//! documents and ad hoc work.

use anyhow::{bail, ensure, Context, Result};
use std::{env, fs, io::Read, path::Path};

/// Source used when a submission does not name one.
pub const DEFAULT_SOURCE: &str = "linear";
const MAX_REQUIREMENTS_BYTES: u64 = 64 * 1024;

pub trait WorkSource {
    /// Name used in submissions and job records.
    fn name(&self) -> &'static str;
    /// Rejects references this source cannot address. The reference is also used in branch names
    /// and paths, so providers should keep it to safe characters.
    fn validate_reference(&self, reference: &str) -> Result<()>;
    /// Environment variables the worker needs from the host for this source.
    fn required_env(&self) -> &'static [&'static str];
    /// Requirements text staged for the worker. `None` means the design skill fetches the
    /// requirements itself.
    fn requirements(&self, reference: &str) -> Result<Option<String>>;
}

/// Linear issues, such as `SA-123`. The design skill reads them through the Linear integration.
pub struct Linear;

impl WorkSource for Linear {
    fn name(&self) -> &'static str {
        "linear"
    }

    fn validate_reference(&self, reference: &str) -> Result<()> {
        let Some((team, number)) = reference.split_once('-') else {
            bail!("Expected Linear ID such as SA-123");
        };
        ensure!(
            team.starts_with(|c: char| c.is_ascii_uppercase())
                && team.bytes().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
                && !number.is_empty()
                && number.bytes().all(|c| c.is_ascii_digit()),
            "Invalid Linear ID"
        );
        Ok(())
    }

    fn required_env(&self) -> &'static [&'static str] {
        &["LINEAR_API_KEY"]
    }

    fn requirements(&self, _reference: &str) -> Result<Option<String>> {
        Ok(None)
    }
}

/// Requirements documents kept in `PIPELINE_TEXT_SOURCE_DIR`, one `REFERENCE.md` per unit of work.
pub struct Text;

impl WorkSource for Text {
    fn name(&self) -> &'static str {
        "text"
    }

    fn validate_reference(&self, reference: &str) -> Result<()> {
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
            Linear.validate_reference(&reference.to_ascii_uppercase()).is_err(),
            "Text references must not look like Linear IDs"
        );
        Ok(())
    }

    fn required_env(&self) -> &'static [&'static str] {
        &[]
    }

    fn requirements(&self, reference: &str) -> Result<Option<String>> {
        self.validate_reference(reference)?;
        let directory = env::var_os("PIPELINE_TEXT_SOURCE_DIR")
            .filter(|value| !value.is_empty())
            .context("Set PIPELINE_TEXT_SOURCE_DIR to the directory of requirement documents")?;
        let path = Path::new(&directory).join(format!("{reference}.md"));
        let metadata = fs::symlink_metadata(&path)
            .with_context(|| format!("No requirements document at {}", path.display()))?;
        ensure!(metadata.is_file(), "Requirements document must be a regular file");
        let mut bytes = Vec::new();
        // One byte past the limit detects an oversized document instead of truncating it.
        fs::File::open(&path)?
            .take(MAX_REQUIREMENTS_BYTES + 1)
            .read_to_end(&mut bytes)
            .with_context(|| format!("Reading {}", path.display()))?;
        ensure!(
            bytes.len() as u64 <= MAX_REQUIREMENTS_BYTES,
            "Requirements document is larger than 64 KiB"
        );
        let text = String::from_utf8_lossy(&bytes).trim().to_owned();
        ensure!(!text.is_empty(), "Requirements document is empty");
        Ok(Some(text))
    }
}

/// Looks up a source by name.
pub fn lookup(name: &str) -> Result<Box<dyn WorkSource>> {
    match name {
        "linear" => Ok(Box::new(Linear)),
        "text" => Ok(Box::new(Text)),
        _ => bail!("Unknown work source {name:?}. Use linear or text"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn text_requirements_are_read_from_the_source_directory() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("cache-spec.md"), "Add a cache.\n").unwrap();
        env::set_var("PIPELINE_TEXT_SOURCE_DIR", directory.path());
        assert_eq!(Text.requirements("cache-spec").unwrap().as_deref(), Some("Add a cache."));
        assert!(Text.requirements("missing").is_err());
        env::remove_var("PIPELINE_TEXT_SOURCE_DIR");
    }

    #[test]
    fn oversized_requirements_are_rejected_not_truncated() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("big.md"), "x".repeat(64 * 1024 + 1)).unwrap();
        env::set_var("PIPELINE_TEXT_SOURCE_DIR", directory.path());
        assert!(Text.requirements("big").is_err());
        env::remove_var("PIPELINE_TEXT_SOURCE_DIR");
    }

    #[test]
    fn text_requirements_refuse_symlinks() {
        let directory = tempfile::tempdir().unwrap();
        let outside = tempfile::NamedTempFile::new().unwrap();
        fs::write(outside.path(), "secret").unwrap();
        std::os::unix::fs::symlink(outside.path(), directory.path().join("linked.md")).unwrap();
        env::set_var("PIPELINE_TEXT_SOURCE_DIR", directory.path());
        assert!(Text.requirements("linked").is_err());
        env::remove_var("PIPELINE_TEXT_SOURCE_DIR");
    }

    #[test]
    fn unknown_sources_are_rejected() {
        assert!(lookup("jira").is_err());
        assert_eq!(lookup("linear").unwrap().name(), "linear");
    }
}
