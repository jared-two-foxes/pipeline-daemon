//! A closed set of development tools, resolved by the supervisor and checked in the worker.
use crate::{capture, git, rust_tools};
use anyhow::{ensure, Context, Result};
pub(crate) use pipeline_core::config::Tools;
use pipeline_core::config::{Bazel, Install, Node, NodeVersion};
use pipeline_core::process::run;
use std::{env, path::Path, process::Command};

pub(crate) fn provision(tools: Tools, checkout: &Path) -> Result<Option<tempfile::TempDir>> {
    if let Some(node) = tools.node {
        provision_node(&node, checkout).context("Preparing Node.js and npm")?;
    }
    if let Some(bazel) = tools.bazel {
        provision_bazel(&bazel).context("Preparing Bazel and C++")?;
    }
    if let Some(spec) = tools.rust {
        let home = rust_tools::provision(&spec).context("Preparing Rust")?;
        rust_tools::activate(&spec, home.as_ref().map(|dir| dir.path()));
        return Ok(home);
    }
    Ok(None)
}

fn provision_node(node: &Node, checkout: &Path) -> Result<()> {
    let major = match node.version {
        NodeVersion::V22 => {
            let path = env::var_os("PATH").context("Missing worker PATH")?;
            let paths = std::iter::once("/opt/node22/node_modules/.bin".into())
                .chain(env::split_paths(&path));
            env::set_var("PATH", env::join_paths(paths)?);
            "22"
        }
        NodeVersion::V24 => "24",
    };
    let version = capture(Command::new("node").arg("--version"))?;
    ensure!(
        version.starts_with(&format!("v{major}.")),
        "Expected Node.js {major}, found {version}"
    );
    let npm = capture(Command::new("npm").arg("--version"))?;
    eprintln!("Worker preflight: Node.js {version}, npm {npm}");
    if let Some(Install::NpmCi) = node.install {
        install_dependencies(checkout)?;
    }
    Ok(())
}

fn install_dependencies(checkout: &Path) -> Result<()> {
    for name in ["package.json", "package-lock.json"] {
        ensure!(
            checkout
                .join(name)
                .symlink_metadata()
                .is_ok_and(|m| m.is_file()),
            "npm-ci requires a regular {name} at the repository root"
        );
    }
    // npm ci replaces node_modules. Never let it remove tracked or unignored work.
    ensure!(
        capture(git(checkout).args(["ls-files", "--", "node_modules"]))?.is_empty()
            && git(checkout)
                .args(["check-ignore", "-q", "node_modules/"])
                .status()?
                .success()
            && !checkout.join("node_modules").is_symlink(),
        "npm-ci requires an ignored, untracked node_modules directory"
    );
    run(Command::new("npm").current_dir(checkout).args([
        "ci",
        "--include=dev",
        "--ignore-scripts",
        "--no-audit",
        "--no-fund",
    ]))
}

fn provision_bazel(bazel: &Bazel) -> Result<()> {
    env::set_var("USE_BAZEL_VERSION", &bazel.version);
    env::set_var("BAZELISK_SKIP_WRAPPER", "true");
    env::set_var("CC", "gcc-14");
    env::set_var("CXX", "g++-14");
    let actual = capture(Command::new("bazel").arg("--version"))?;
    ensure!(
        actual == format!("bazel {}", bazel.version),
        "Expected Bazel {}, found {actual}",
        bazel.version
    );
    let gcc = capture(Command::new("gcc-14").arg("-dumpversion"))?;
    let gxx = capture(Command::new("g++-14").arg("-dumpversion"))?;
    ensure!(gcc == "14" && gxx == "14", "Expected GCC and G++ 14");
    run(Command::new("pkg-config").args(["--print-errors", "--exists", "sdl2", "gl"]))?;
    eprintln!("Worker preflight: {actual}, GCC {gcc}, SDL2 and OpenGL");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn npm_ci_protects_unignored_and_tracked_work() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        capture(git(dir).args(["init", "-q"])).unwrap();
        fs::write(dir.join("package.json"), "{}").unwrap();
        assert!(install_dependencies(dir)
            .unwrap_err()
            .to_string()
            .contains("package-lock.json"));
        fs::write(dir.join("package-lock.json"), "{}").unwrap();
        fs::create_dir(dir.join("node_modules")).unwrap();
        fs::write(dir.join("node_modules/keep"), "source").unwrap();
        assert!(install_dependencies(dir)
            .unwrap_err()
            .to_string()
            .contains("ignored"));
        capture(git(dir).args(["add", "node_modules/keep"])).unwrap();
        fs::write(dir.join(".gitignore"), "node_modules/\n").unwrap();
        assert!(install_dependencies(dir)
            .unwrap_err()
            .to_string()
            .contains("untracked"));
        assert_eq!(
            fs::read_to_string(dir.join("node_modules/keep")).unwrap(),
            "source"
        );
    }

    #[test]
    #[ignore = "requires npm"]
    fn npm_ci_does_not_run_repository_lifecycle_scripts() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        capture(git(repo).args(["init", "-q"])).unwrap();
        std::fs::write(repo.join(".gitignore"), "node_modules/\n").unwrap();
        std::fs::write(
            repo.join("package.json"),
            r#"{"name":"fixture","version":"1.0.0","scripts":{"prepare":"exit 42"}}"#,
        )
        .unwrap();
        std::fs::write(repo.join("package-lock.json"),
        r#"{"name":"fixture","version":"1.0.0","lockfileVersion":3,"packages":{"":{"name":"fixture","version":"1.0.0"}}}"#).unwrap();
        install_dependencies(repo).unwrap();
    }
}
