//! Provision the requested Rust tools inside the disposable worker, before starting Pi.
use crate::capture;
use anyhow::{ensure, Context, Result};
use pipeline_core::config::{Component, RustSpec};
use pipeline_core::process::run;
use std::{path::Path, process::Command};

fn verify(spec: &RustSpec, home: Option<&Path>) -> Result<()> {
    let check = |program: &str, args: &[&str]| -> Result<String> {
        let mut command = Command::new(program);
        command
            .args(args)
            .arg("--version")
            .env("RUSTUP_TOOLCHAIN", spec.channel())
            .env("RUSTUP_AUTO_INSTALL", "0");
        if let Some(path) = home {
            command.env("RUSTUP_HOME", path);
        }
        capture(&mut command).with_context(|| format!("Verifying {program} {args:?}"))
    };
    let rustc = check("rustc", &[])?;
    let version = rustc
        .strip_prefix("rustc ")
        .and_then(|v| v.split_whitespace().next())
        .context("Missing rustc version")?;
    let channel = spec.channel();
    let matches = match channel {
        "stable" => !version.contains('-'),
        "nightly" | "beta" => version.contains(channel),
        _ => {
            version == channel
                || version
                    .strip_prefix(channel)
                    .is_some_and(|suffix| suffix.starts_with('.'))
        }
    };
    ensure!(matches, "Expected Rust {channel}, found {version}");
    check("cargo", &[])?;
    for component in &spec.components {
        match component {
            Component::Rustfmt => {
                check("rustfmt", &[])?;
                check("cargo", &["fmt"])?;
            }
            Component::Clippy => {
                check("cargo", &["clippy"])?;
            }
        }
    }
    Ok(())
}

pub(crate) fn provision(spec: &RustSpec) -> Result<Option<tempfile::TempDir>> {
    let version = spec.channel();
    eprintln!("Worker preflight: Rust {version} {:?}", spec.components);
    if verify(spec, None).is_ok() {
        return Ok(None);
    }
    // The image's rustup home belongs to root. Never modify it or the mounted checkout.
    let home = tempfile::tempdir()?;
    let mut install = Command::new("rustup");
    install.env("RUSTUP_HOME", home.path()).args([
        "toolchain",
        "install",
        version,
        "--profile",
        "minimal",
        "--no-self-update",
    ]);
    for component in &spec.components {
        install.args(["--component", component.name()]);
    }
    run(&mut install)
        .with_context(|| format!("Installing Rust {version} {:?}", spec.components))?;
    verify(spec, Some(home.path()))?;
    Ok(Some(home))
}

pub(crate) fn activate(spec: &RustSpec, home: Option<&Path>) {
    std::env::set_var("RUSTUP_TOOLCHAIN", spec.channel());
    if let Some(path) = home {
        std::env::set_var("RUSTUP_HOME", path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "downloads the SA-733 Rust toolchain using rustup"]
    fn installs_and_verifies_pinned_rustfmt() {
        let spec = RustSpec::from_toolchain(
            "[toolchain]\nchannel = '1.100.1'\ncomponents = ['rustfmt']",
            None,
        )
        .unwrap();
        let home = provision(&spec).unwrap();
        let project = tempfile::tempdir().unwrap();
        std::fs::create_dir(project.path().join("src")).unwrap();
        std::fs::write(
            project.path().join("Cargo.toml"),
            "[package]\nname = 'fixture'\nversion = '0.1.0'\nedition = '2021'\n",
        )
        .unwrap();
        std::fs::write(project.path().join("src/main.rs"), "fn main() {}\n").unwrap();
        let mut fmt = Command::new("cargo");
        fmt.current_dir(project.path())
            .env("RUSTUP_TOOLCHAIN", spec.channel())
            .args(["fmt", "--check"]);
        if let Some(dir) = home.as_ref() {
            fmt.env("RUSTUP_HOME", dir.path());
        }
        run(&mut fmt).unwrap();
    }
}
