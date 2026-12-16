//! Read the optional worker manifest from the recorded baseline, never the worktree.

use crate::{capture, git, sha};
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::path::Path;
use yaml_rust2::{parser::{Event, Parser}, scanner::TScalarStyle};

const PATH: &str = ".daemon/services.yml";
const MAX_BYTES: usize = 8 * 1024;
// RESERVED_KEYWORD entries in PostgreSQL 16 src/include/parser/kwlist.h.
const RESERVED_WORDS: &str = "all analyse analyze and any array as asc asymmetric both case cast \
    check collate column constraint create current_catalog current_date current_role current_time \
    current_timestamp current_user default deferrable desc distinct do else end except false fetch \
    for foreign from grant group having in initially intersect into lateral leading limit localtime \
    localtimestamp not null offset on only or order placing primary references returning select \
    session_user some symmetric system_user table then to trailing true union unique user using \
    variadic when where window with";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PostgresSpec {
    pub(crate) database: String,
    pub(crate) allow_create_database: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u64,
    services: Services,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Services {
    postgres: Postgres,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Postgres {
    r#type: String,
    version: u64,
    database: String,
    #[serde(default)]
    allow_create_database: bool,
}

pub(crate) fn load(checkout: &Path, baseline: &str) -> Result<Option<PostgresSpec>> {
    ensure!(sha(baseline), "Invalid baseline for worker service manifest");
    let entry = capture(git(checkout).args(["--no-replace-objects", "ls-tree", baseline, "--", PATH]))?;
    if entry.is_empty() {
        return Ok(None);
    }
    let (metadata, name) = entry.split_once('\t').context("Invalid manifest tree entry")?;
    let fields: Vec<_> = metadata.split_ascii_whitespace().collect();
    let ["100644" | "100755", "blob", oid] = fields.as_slice() else {
        bail!("{PATH} must be a regular tracked file");
    };
    ensure!(name == PATH && sha(oid), "Invalid manifest tree entry");
    let size: usize = capture(git(checkout).args(["--no-replace-objects", "cat-file", "-s", oid]))?
        .parse().context("Invalid manifest blob size")?;
    ensure!(size <= MAX_BYTES, "{PATH} exceeds {MAX_BYTES} bytes");
    let output = git(checkout).args(["--no-replace-objects", "cat-file", "blob", oid]).output()
        .context("Reading worker service manifest")?;
    ensure!(output.status.success() && output.stdout.len() == size, "Could not read manifest blob");
    let text = std::str::from_utf8(&output.stdout).map_err(|_| anyhow::anyhow!("{PATH} must be UTF-8"))?;
    parse(text).map(Some)
}

fn next(parser: &mut Parser<impl Iterator<Item = char>>) -> Result<Event> {
    parser.next_token().map(|(event, _)| event).map_err(|_| anyhow::anyhow!("Invalid YAML in {PATH}"))
}

// Accept only scalar values and shallow maps. Reject YAML aliases, tags and
// anchors before any expansion, as well as duplicate keys and extra documents.
fn mapping(parser: &mut Parser<impl Iterator<Item = char>>, depth: u8) -> Result<Value> {
    ensure!(depth <= 3, "Unexpected nesting in {PATH}");
    let mut map = Map::new();
    loop {
        let key = match next(parser)? {
            Event::MappingEnd => return Ok(Value::Object(map)),
            Event::Scalar(key, _, 0, None) => key,
            _ => bail!("Expected a simple mapping in {PATH}"),
        };
        ensure!(!map.contains_key(&key), "Duplicate key in {PATH}");
        let value = match next(parser)? {
            Event::MappingStart(0, None) => mapping(parser, depth + 1)?,
            Event::Scalar(value, style, 0, None) => {
                if style == TScalarStyle::Plain {
                    match value.as_str() {
                        "true" => Value::Bool(true),
                        "false" => Value::Bool(false),
                        "1" => Value::from(1),
                        "16" => Value::from(16),
                        _ => Value::String(value),
                    }
                } else {
                    Value::String(value)
                }
            }
            _ => bail!("Unsupported YAML value in {PATH}"),
        };
        map.insert(key, value);
    }
}

fn parse(text: &str) -> Result<PostgresSpec> {
    ensure!(!text.trim_start_matches('\u{feff}').lines().any(|line| line.starts_with('%')),
        "YAML directives are not supported in {PATH}");
    let mut parser = Parser::new_from_str(text);
    ensure!(next(&mut parser)? == Event::StreamStart && next(&mut parser)? == Event::DocumentStart
        && next(&mut parser)? == Event::MappingStart(0, None), "Expected one mapping in {PATH}");
    let value = mapping(&mut parser, 1)?;
    ensure!(next(&mut parser)? == Event::DocumentEnd && next(&mut parser)? == Event::StreamEnd,
        "Expected one document in {PATH}");
    let Manifest { version, services: Services { postgres } } = serde_json::from_value(value)
        .map_err(|_| anyhow::anyhow!("Invalid {PATH} schema (see README)"))?;
    ensure!(version == 1 && postgres.r#type == "postgres" && postgres.version == 16,
        "{PATH} requires version 1 and a Postgres 16 service");
    let database = postgres.database;
    ensure!(database.len() <= 63 && database.starts_with(|c: char| c.is_ascii_lowercase())
        && database.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !matches!(database.as_str(), "postgres" | "template0" | "template1")
        && !RESERVED_WORDS.split_ascii_whitespace().any(|keyword| keyword == database),
        "Invalid or reserved database name in {PATH}");
    Ok(PostgresSpec { database, allow_create_database: postgres.allow_create_database })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    const VALID: &str = "version: 1\nservices:\n  postgres:\n    type: postgres\n    version: 16\n    database: ordna_test\n";

    #[test]
    fn parses_postgres_with_an_opt_in_to_create_databases() {
        assert_eq!(parse(VALID).unwrap(), PostgresSpec { database: "ordna_test".into(), allow_create_database: false });
        assert!(parse(&format!("{VALID}    allow_create_database: true\n")).unwrap().allow_create_database);
    }

    #[test]
    fn rejects_unknown_fields_and_unsafe_yaml_without_echoing_values() {
        for input in [
            format!("{VALID}    options: test_secret\n"),
            format!("{VALID}    allow_create_database: 'true'\n"),
            format!("{VALID}    database: duplicate\n"),
            format!("{VALID}---\n{VALID}"),
            format!("%YAML 1.2\n---\n{VALID}"),
            VALID.replace("database: ordna_test", "database: &value ordna_test"),
            VALID.replace("database: ordna_test", "database: *value"),
            VALID.replace("database: ordna_test", "database: !!str ordna_test"),
            VALID.replace("database: ordna_test", "database: [ordna_test]"),
            VALID.replace("database: ordna_test", "database: {a: {b: invalid}}"),
            VALID.replace("database: ordna_test", "database: 'test_secret;drop'"),
            VALID.replace("ordna_test", "template1"),
            VALID.replace("ordna_test", "select"),
            VALID.replace("version: 16", "version: 17"),
        ] {
            assert!(!parse(&input).unwrap_err().to_string().contains("test_secret"));
        }
    }

    fn repo() -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        capture(git(root.path()).args(["init", "-q"])).unwrap();
        fs::create_dir(root.path().join(".daemon")).unwrap();
        root
    }

    fn commit(repo: &Path) -> String {
        capture(git(repo).args(["add", "--all"])).unwrap();
        capture(git(repo).args(["-c", "user.name=Test", "-c", "user.email=test@example.test",
            "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "fixture"])).unwrap();
        capture(git(repo).args(["rev-parse", "HEAD"])).unwrap()
    }

    #[test]
    fn reads_only_the_recorded_baseline() {
        let root = repo();
        let absent = commit(root.path());
        fs::write(root.path().join(PATH), VALID).unwrap();
        assert!(load(root.path(), &absent).unwrap().is_none());
        let baseline = commit(root.path());
        fs::write(root.path().join(PATH), "invalid revised manifest").unwrap();
        commit(root.path());
        assert_eq!(load(root.path(), &baseline).unwrap().unwrap().database, "ordna_test");
    }

    #[test]
    fn old_root_manifest_does_not_activate_services() {
        let root = repo();
        fs::write(root.path().join(".pipeline-worker.yml"), VALID).unwrap();
        let baseline = commit(root.path());
        assert!(load(root.path(), &baseline).unwrap().is_none());
    }

    #[test]
    fn does_not_follow_a_symlinked_manifest_directory() {
        let root = repo();
        fs::create_dir(root.path().join("alternative")).unwrap();
        fs::write(root.path().join("alternative/services.yml"), VALID).unwrap();
        fs::remove_dir(root.path().join(".daemon")).unwrap();
        symlink("alternative", root.path().join(".daemon")).unwrap();
        let baseline = commit(root.path());
        assert!(load(root.path(), &baseline).unwrap().is_none());
    }

    #[test]
    fn rejects_symlinks_and_large_blobs() {
        let root = repo();
        let path = root.path().join(PATH);
        symlink("another-file", &path).unwrap();
        let baseline = commit(root.path());
        assert!(load(root.path(), &baseline).unwrap_err().to_string().contains("regular"));
        fs::remove_file(&path).unwrap();
        fs::write(&path, "x".repeat(MAX_BYTES + 1)).unwrap();
        let baseline = commit(root.path());
        assert!(load(root.path(), &baseline).unwrap_err().to_string().contains("exceeds"));
    }
}
