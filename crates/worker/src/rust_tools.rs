//! Provision the requested Rust tools inside the disposable worker, before starting Pi.
use crate::capture;
use anyhow::{ensure, Context, Result};
use pipeline_core::process::run;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, path::Path, process::Command};

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
enum Component {
    Rustfmt,
    Clippy,
}

impl Component {
    fn name(&self) -> &'static str {
        match self {
            Self::Rustfmt => "rustfmt",
            Self::Clippy => "clippy",
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RustSpec {
    version: Option<String>,
    #[serde(default)]
    components: BTreeSet<Component>,
}

#[derive(Deserialize)]
struct ToolchainFile {
    toolchain: Toolchain,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Toolchain {
    channel: String,
    #[serde(default)]
    components: BTreeSet<Component>,
    profile: Option<String>,
}

impl RustSpec {
    pub(crate) fn validate(self) -> Result<Self> {
        ensure!(
            self.version.is_some() || !self.components.is_empty(),
            "Specify a Rust version or components"
        );
        let channel = self.channel();
        let numeric = channel.split('.').all(|part| {
            !part.is_empty() && part.len() <= 4 && part.bytes().all(|b| b.is_ascii_digit())
        }) && matches!(channel.split('.').count(), 2 | 3);
        ensure!(
            numeric || matches!(channel, "stable" | "nightly" | "beta"),
            "Expected a numeric Rust version, stable, beta or nightly"
        );
        Ok(self)
    }

    pub(crate) fn from_toolchain(text: &str, request: Option<Self>) -> Result<Self> {
        let ToolchainFile { toolchain } = toml::from_str(text).map_err(|_| {
            anyhow::anyhow!("Invalid or unsupported rust-toolchain.toml (see README)")
        })?;
        ensure!(
            matches!(
                toolchain.profile.as_deref(),
                None | Some("minimal" | "default")
            ),
            "Unsupported Rust toolchain profile"
        );
        let mut spec = Self {
            version: Some(toolchain.channel),
            components: toolchain.components,
        };
        // The default rustup profile includes both tools even if the list omits them.
        if toolchain.profile.as_deref() != Some("minimal") {
            spec.components
                .extend([Component::Rustfmt, Component::Clippy]);
        }
        if let Some(request) = request {
            ensure!(
                request.version.is_none() || request.version == spec.version,
                "Conflicting Rust versions in .daemon/services.yml and rust-toolchain.toml"
            );
            spec.components.extend(request.components);
        }
        spec.validate()
    }

    fn channel(&self) -> &str {
        self.version.as_deref().unwrap_or("stable")
    }

    fn verify(&self, home: Option<&Path>) -> Result<()> {
        let check = |program: &str, args: &[&str]| -> Result<String> {
            let mut command = Command::new(program);
            command
                .args(args)
                .arg("--version")
                .env("RUSTUP_TOOLCHAIN", self.channel())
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
        let channel = self.channel();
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
        for component in &self.components {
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

    pub(crate) fn provision(&self) -> Result<Option<tempfile::TempDir>> {
        let version = self.channel();
        eprintln!("Worker preflight: Rust {version} {:?}", self.components);
        if self.verify(None).is_ok() {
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
        for component in &self.components {
            install.args(["--component", component.name()]);
        }
        run(&mut install)
            .with_context(|| format!("Installing Rust {version} {:?}", self.components))?;
        self.verify(Some(home.path()))?;
        Ok(Some(home))
    }

    pub(crate) fn activate(&self, home: Option<&Path>) {
        std::env::set_var("RUSTUP_TOOLCHAIN", self.channel());
        if let Some(path) = home {
            std::env::set_var("RUSTUP_HOME", path);
        }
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
        let home = spec.provision().unwrap();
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
