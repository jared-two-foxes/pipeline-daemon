//! Apply only the configured SQLx migrations, before starting Delivery.
use anyhow::{bail, ensure, Context, Result};
use pipeline_core::config::Migrations;
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

fn source(checkout: &Path, spec: &Migrations) -> Result<PathBuf> {
    spec.validate()?;
    let mut dir = checkout.canonicalize()?;
    for part in spec.directory.split('/') {
        dir.push(part);
        ensure!(
            dir.symlink_metadata()?.is_dir(),
            "Expected a real migration directory"
        );
    }
    let mut found = false;
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        ensure!(!kind.is_symlink(), "Migration symlinks are forbidden");
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.ends_with(".sql") {
            ensure!(
                kind.is_file()
                    && name
                        .split_once('_')
                        .is_some_and(|(v, _)| v.parse::<i64>().is_ok()),
                "Invalid SQLx migration file"
            );
            found |= !name.ends_with(".down.sql");
        }
    }
    ensure!(found, "No forward SQLx migrations found");
    Ok(dir)
}

pub(crate) fn provision(checkout: &Path, spec: &Migrations) -> Result<()> {
    let dir = source(checkout, spec).context("PostgreSQL migration directory invalid")?;
    let url =
        std::env::var("DATABASE_URL").context("PostgreSQL migration requires managed database")?;
    ensure!(
        crate::service_runtime::managed_url(&url),
        "PostgreSQL migration requires managed database"
    );
    // Keep project dotenv files and provider credentials out of the CLI process.
    let work = tempfile::tempdir().context("PostgreSQL migration workspace unavailable")?;
    eprintln!("Applying SQLx migrations to disposable PostgreSQL");
    let status = Command::new("/usr/bin/timeout")
        .arg("--kill-after=5s")
        .arg(spec.timeout_seconds.to_string())
        .args(["/usr/local/cargo/bin/sqlx", "migrate", "run", "--source"])
        .arg(dir)
        .current_dir(work.path())
        .env_clear()
        .env("DATABASE_URL", url)
        .stdin(Stdio::null())
        // SQL errors and notices may include secrets or forged pipeline markers.
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .context("PostgreSQL migration could not start")?;
    match status.code() {
        Some(0) => Ok(()),
        Some(124) => bail!(
            "PostgreSQL migration timed out after {}s",
            spec.timeout_seconds
        ),
        Some(126 | 127) => bail!("PostgreSQL migration requires SQLx CLI in the worker image"),
        _ => bail!(
            "PostgreSQL migration failed ({status}). Check SQLx migrations in {}",
            spec.directory
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn settings() -> Migrations {
        Migrations {
            provider: "sqlx".into(),
            directory: "migrations".into(),
            timeout_seconds: 120,
        }
    }

    #[test]
    fn requires_real_directory_and_forward_files() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("migrations");
        let check = || source(root.path(), &settings());
        assert!(check().is_err());
        fs::create_dir(&dir)?;
        assert!(check().is_err());
        fs::write(dir.join("1_init.down.sql"), "")?;
        assert!(check().is_err());
        fs::write(dir.join("1_init.up.sql"), "")?;
        check()?;
        symlink("/etc/passwd", dir.join("2_escape.sql"))?;
        assert!(check().is_err());
        symlink(&dir, root.path().join("alias"))?;
        assert!(source(
            root.path(),
            &Migrations {
                directory: "alias".into(),
                ..settings()
            }
        )
        .is_err());
        Ok(())
    }

    #[test]
    fn migration_config_round_trip() -> Result<()> {
        use pipeline_core::config::{parse, Config};
        let yaml = "version: 1\nservices:\n  postgres:\n    type: postgres\n    version: 16\n    database: ordna_test\n    migrations:\n      provider: sqlx\n      directory: migrations\n      timeout_seconds: 120\n";
        let config: Config = serde_json::from_str(&serde_json::to_string(&parse(yaml)?)?)?;
        assert_eq!(
            config.into_spec().postgres.unwrap().migrations,
            Some(settings())
        );
        for (key, value) in [
            ("sqlx", "shell"),
            ("120", "0"),
            ("120", "601"),
            ("120", "'120'"),
            ("directory: migrations", "directory: /tmp"),
            ("directory: migrations", "directory: db/../outside"),
            ("120", "120\n      command: echo"),
        ] {
            assert!(parse(&yaml.replace(key, value)).is_err());
        }
        Ok(())
    }
}
