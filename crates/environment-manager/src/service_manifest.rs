//! Resolve submitted settings or the baseline manifest, then validate native pins.
use crate::{capture, git, sha};
use anyhow::{bail, ensure, Context, Result};
use pipeline_core::config::{self, Bazel, Config, RustSpec, WorkerSpec, MAX_BYTES};
#[cfg(test)]
use pipeline_core::config::PostgresSpec;
use std::path::Path;

const PATH: &str = ".daemon/services.yml";

pub(crate) fn load(checkout: &Path, baseline: &str, submitted: Option<Config>) -> Result<WorkerSpec> {
    let from_repository = submitted.is_none();
    let config = match submitted {
        Some(config) => Some(config),
        None => baseline_file(checkout, baseline, PATH)?
            .map(|text| config::parse(&text)).transpose()?,
    };
    ensure!(!from_repository || config.as_ref().and_then(Config::delivery).is_none(),
        "Delivery policy requires submitted config");
    let mut spec = config.map(Config::into_spec).unwrap_or_default();
    if let Some(text) = baseline_file(checkout, baseline, "rust-toolchain.toml")? {
        spec.tools.rust = Some(RustSpec::from_toolchain(&text, spec.tools.rust)?);
    }
    if let Some(pin) = baseline_file(checkout, baseline, ".bazelversion")? {
        let version = pin.trim();
        ensure!(spec.tools.bazel.as_ref().is_none_or(|b| b.version == version),
            "Conflicting Bazel versions in worker config and .bazelversion");
        spec.tools.bazel = Some(Bazel::new(version)?);
    }
    Ok(spec)
}

fn baseline_file(checkout: &Path, baseline: &str, path: &str) -> Result<Option<String>> {
    ensure!(sha(baseline), "Invalid baseline for worker configuration");
    let entry = capture(git(checkout).args(["--no-replace-objects", "ls-tree", baseline, "--", path]))?;
    if entry.is_empty() {
        return Ok(None);
    }
    let (metadata, name) = entry.split_once('\t').context("Invalid manifest tree entry")?;
    let fields: Vec<_> = metadata.split_ascii_whitespace().collect();
    let ["100644" | "100755", "blob", oid] = fields.as_slice() else {
        bail!("{path} must be a regular tracked file");
    };
    ensure!(name == path && sha(oid), "Invalid manifest tree entry");
    let size: usize = capture(git(checkout).args(["--no-replace-objects", "cat-file", "-s", oid]))?
        .parse().context("Invalid configuration blob size")?;
    ensure!(size <= MAX_BYTES, "{path} exceeds {MAX_BYTES} bytes");
    let output = git(checkout).args(["--no-replace-objects", "cat-file", "blob", oid]).output()
        .context("Reading worker configuration")?;
    ensure!(output.status.success() && output.stdout.len() == size, "Could not read configuration blob");
    let text = std::str::from_utf8(&output.stdout).map_err(|_| anyhow::anyhow!("{path} must be UTF-8"))?;
    Ok(Some(text.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    use pipeline_core::config::Tools;

    fn parse(text: &str) -> Result<WorkerSpec> {
        config::parse(text).map(Config::into_spec)
    }

    const VALID: &str = "version: 1\nservices:\n  postgres:\n    type: postgres\n    version: 16\n    database: ordna_test\n";

    #[test]
    fn parses_postgres_with_an_opt_in_to_create_databases() {
        assert_eq!(parse(VALID).unwrap().postgres.unwrap(), PostgresSpec { database: "ordna_test".into(), allow_create_database: false, migrations: None });
        assert!(parse(&format!("{VALID}    allow_create_database: true\n")).unwrap().postgres.unwrap().allow_create_database);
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
    fn tools_are_independent_of_postgres() {
        let tools = "tools:\n  rust:\n    version: '1.100.1'\n    components:\n      - rustfmt\n      - clippy\n";
        let only = parse(&format!("version: 1\n{tools}")).unwrap();
        assert!(only.postgres.is_none());
        let combined = parse(&format!("{VALID}{tools}")).unwrap();
        assert_eq!(combined.postgres.unwrap().database, "ordna_test");
        for request in [only.tools.rust, combined.tools.rust] {
            let json = serde_json::to_value(request.unwrap()).unwrap();
            assert_eq!(json["version"], "1.100.1");
            assert_eq!(json["components"], serde_json::json!(["rustfmt", "clippy"]));
        }
        assert!(parse(VALID).unwrap().tools.rust.is_none());
    }

    #[test]
    fn detects_and_merges_only_baseline_toolchain_settings() {
        let root = repo();
        let repo = root.path();
        let file = repo.join("rust-toolchain.toml");
        fs::write(&file, "[toolchain]\nchannel = '1.100.1'\nprofile = 'minimal'\ncomponents = ['clippy']").unwrap();
        let standalone = commit(repo);
        fs::write(repo.join(PATH), "version: 1\ntools:\n  rust:\n    components: [rustfmt, clippy]").unwrap();
        let combined = commit(repo);
        fs::write(&file, "[toolchain]\nchannel = 'beta'").unwrap();
        fs::write(repo.join(PATH), "invalid").unwrap();
        let single = serde_json::to_value(load(repo, &standalone, None).unwrap().tools.rust).unwrap();
        assert_eq!(single["components"], serde_json::json!(["clippy"]));
        let both = serde_json::to_value(load(repo, &combined, None).unwrap().tools.rust).unwrap();
        assert_eq!(both["version"], "1.100.1");
        assert_eq!(both["components"], serde_json::json!(["rustfmt", "clippy"]));
        fs::write(repo.join(PATH), "version: 1\ntools:\n  rust:\n    version: stable").unwrap();
        assert!(load(repo, &commit(repo), None).unwrap_err().to_string().contains("Conflicting"));
    }

    #[test]
    fn rejects_unsupported_tool_configuration() {
        for input in [
            "version: '--help'", "version: '../bad'", "version: '1.2.3;echo'",
            "components: [unknown]", "components: [!!str rustfmt]", "components: [[rustfmt]]",
            "components: [&anchor rustfmt]", "components: []", "install: test_secret",
        ] {
            let yaml = format!("version: 1\ntools:\n  rust:\n    {input}");
            assert!(!parse(&yaml).unwrap_err().to_string().contains("test_secret"));
        }
        assert!(parse("version: 1").is_err());
        assert!(parse("version: 1\ntools:\n  rust: [stable]").is_err());
        assert!(RustSpec::from_toolchain("[toolchain]\npath = '/tmp/custom'", None).is_err());
    }

    #[test]
    fn combines_node_bazel_rust_and_postgres() {
        let config = format!("{VALID}tools:
  node:
    version: '22'
    install: npm-ci
  bazel:
    version: '8.4.2'
  rust:
    components: [rustfmt]");
        let spec = parse(&config).unwrap();
        assert!(spec.postgres.is_some());
        let wire = serde_json::to_string(&spec.tools).unwrap();
        let worker = serde_json::from_str::<Tools>(&wire).unwrap();
        worker.validate().unwrap();
        let received = serde_json::to_value(worker).unwrap();
        assert_eq!(received["node"]["version"], "22");
        assert_eq!(received["node"]["install"], "npm-ci");
        assert_eq!(received["bazel"]["version"], "8.4.2");
        assert_eq!(received["rust"]["components"][0], "rustfmt");
        assert!(parse("version: 1\ntools:\n  node:\n    version: 24").unwrap().postgres.is_none());
        assert!(parse(VALID).unwrap().tools.is_empty());
    }

    #[test]
    fn bazel_pin_comes_from_the_recorded_baseline() {
        let root = repo();
        let repo = root.path();
        let file = repo.join(".bazelversion");
        fs::write(&file, "8.4.2\n").unwrap();
        let initial = commit(repo);
        fs::write(&file, "8.5.0").unwrap();
        assert_eq!(load(repo, &initial, None).unwrap().tools.bazel.unwrap().version, "8.4.2");
        fs::write(repo.join(PATH), "version: 1\ntools:\n  bazel:\n    version: 8.4.2").unwrap();
        assert!(load(repo, &commit(repo), None).unwrap_err().to_string().contains("Conflicting"));
        fs::write(&file, "8.4.2").unwrap();
        assert!(load(repo, &commit(repo), None).is_ok());
    }

    #[test]
    fn rejects_unsupported_node_installers_and_bazel_selectors() {
        for tool in [
            "node: {version: 20}", "node: {version: 22, install: 'npm run build'}",
            "bazel: {version: latest}", "bazel: {version: '../bazel'}",
            "bazel: {version: '8.4.2;echo'}", "bazel: {version: 8.4.2, wrapper: true}",
        ] {
            assert!(parse(&format!("version: 1\ntools:\n  {tool}")).is_err(), "{tool}");
        }
        assert!(parse("version: 1\ntools: {}").is_err());
    }

    #[test]
    fn worker_plan_retains_migrations_without_host_database_settings() {
        let root = repo();
        let baseline = commit(root.path());
        let submitted = config::parse(r#"version: 1
services:
  postgres:
    type: postgres
    version: 16
    database: ordna_test
    migrations:
      provider: sqlx
      directory: migrations
      timeout_seconds: 120
"#).unwrap();
        let plan = crate::resolve(root.path(), &baseline, Some(submitted)).unwrap();
        assert_eq!(plan.postgres.unwrap().database, "ordna_test");
        let worker = serde_json::to_value(plan.environment).unwrap();
        assert_eq!(worker["migrations"]["directory"], "migrations");
        assert!(!worker.to_string().contains("ordna_test"));
    }

    #[test]
    fn delivery_requires_operator_submission_and_survives_transport() {
        let text = "version: 1
delivery:
  approval: required
  defaultBranch: main
  protectedBranches: [release]
  buildCommand: [cargo, build]
  testCommand: [cargo, test]
  testSuccessPattern: '12 passed'
  maxRetries: 1
  maxRecoveries: 2
";
        let config = config::parse(text).unwrap();
        let wire = serde_json::to_string(&config).unwrap();
        assert_eq!(serde_json::from_str::<Config>(&wire).unwrap(), config);
        assert!(config.delivery().is_some());
        let root = repo();
        fs::write(root.path().join(PATH), text).unwrap();
        let baseline = commit(root.path());
        assert!(load(root.path(), &baseline, None).is_err());
        assert!(load(root.path(), &baseline, Some(config)).is_ok());
        for (key, replacement) in [
            ("required", "skip"),
            ("[cargo, test]", "[]"),
            ("12 passed", ""),
            ("maxRetries: 1", "maxRetries: -1"),
            ("maxRecoveries: 2", "maxRecoveries: 65536"),
        ] {
            assert!(config::parse(&text.replace(key, replacement)).is_err());
        }
    }

    #[test]
    fn submitted_config_replaces_the_manifest_but_respects_native_pins() {
        let root = repo();
        let repo = root.path();
        let config = config::parse("version: 1\ntools: {bazel: {version: '8.4.2'}}").unwrap();
        let empty = commit(repo);
        let spec = load(repo, &empty, Some(config.clone())).unwrap();
        assert_eq!(spec.tools.bazel.unwrap().version, "8.4.2");
        assert!(!repo.join(PATH).exists());
        fs::write(repo.join(PATH), VALID).unwrap();
        let baseline = commit(repo);
        assert!(load(repo, &baseline, None).unwrap().postgres.is_some());
        assert!(load(repo, &baseline, Some(config.clone())).unwrap().postgres.is_none());
        fs::write(repo.join(".bazelversion"), "8.5.0").unwrap();
        assert!(load(repo, &commit(repo), Some(config)).is_err());
    }

    #[test]
    fn reads_only_the_recorded_baseline() {
        let root = repo();
        let absent = commit(root.path());
        fs::write(root.path().join(PATH), VALID).unwrap();
        assert!(load(root.path(), &absent, None).unwrap().postgres.is_none());
        let baseline = commit(root.path());
        fs::write(root.path().join(PATH), "invalid revised manifest").unwrap();
        commit(root.path());
        assert_eq!(load(root.path(), &baseline, None).unwrap().postgres.unwrap().database, "ordna_test");
    }

    #[test]
    fn old_root_manifest_does_not_activate_services() {
        let root = repo();
        fs::write(root.path().join(".pipeline-worker.yml"), VALID).unwrap();
        let baseline = commit(root.path());
        assert!(load(root.path(), &baseline, None).unwrap().postgres.is_none());
    }

    #[test]
    fn does_not_follow_a_symlinked_manifest_directory() {
        let root = repo();
        fs::create_dir(root.path().join("alternative")).unwrap();
        fs::write(root.path().join("alternative/services.yml"), VALID).unwrap();
        fs::remove_dir(root.path().join(".daemon")).unwrap();
        symlink("alternative", root.path().join(".daemon")).unwrap();
        let baseline = commit(root.path());
        assert!(load(root.path(), &baseline, None).unwrap().postgres.is_none());
    }

    #[test]
    fn rejects_symlinks_and_large_blobs() {
        let root = repo();
        let path = root.path().join(PATH);
        symlink("another-file", &path).unwrap();
        let baseline = commit(root.path());
        assert!(load(root.path(), &baseline, None).unwrap_err().to_string().contains("regular"));
        fs::remove_file(&path).unwrap();
        fs::write(&path, "x".repeat(MAX_BYTES + 1)).unwrap();
        let baseline = commit(root.path());
        assert!(load(root.path(), &baseline, None).unwrap_err().to_string().contains("exceeds"));
    }
}
