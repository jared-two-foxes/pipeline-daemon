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

const NPM_VERSION: &str = "12.2.3";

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
    ensure!(
        npm == NPM_VERSION,
        "Expected npm {NPM_VERSION}, found {npm}"
    );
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
    ensure!(
        matches!(checkout.join("npm-shrinkwrap.json").symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound),
        "npm-ci does not support npm-shrinkwrap.json"
    );
    let package: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&std::fs::read(checkout.join("package.json"))?)?;
    ensure!(
        !package.contains_key("workspaces"),
        "npm-ci does not support workspaces"
    );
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

fn resolve_bazel(bazel: &Bazel) -> Result<std::path::PathBuf> {
    // Bazelisk prepends the selected release directory to its child PATH.
    // Resolve outside the repository and never log the environment dump.
    let cwd = tempfile::tempdir()?;
    let output = capture(
        Command::new("bazel")
            .current_dir(cwd.path())
            .env("USE_BAZEL_VERSION", &bazel.version)
            .env("BAZELISK_SKIP_WRAPPER", "true")
            .arg("--print_env"),
    )?;
    let dir = output
        .lines()
        .find_map(|line| line.strip_prefix("PATH="))
        .and_then(|path| env::split_paths(path).next())
        .filter(|dir| dir.is_absolute())
        .context("Missing Bazelisk release directory")?;
    let actual = capture(Command::new(dir.join("bazel")).arg("--version"))?;
    ensure!(
        actual == format!("bazel {}", bazel.version),
        "Expected Bazel {}, found {actual}",
        bazel.version
    );
    Ok(dir)
}

fn provision_bazel(bazel: &Bazel) -> Result<()> {
    let dir = resolve_bazel(bazel)?;
    let path = env::var_os("PATH").context("Missing worker PATH")?;
    env::set_var(
        "PATH",
        env::join_paths(std::iter::once(dir).chain(env::split_paths(&path)))?,
    );
    env::set_var("CC", "gcc-14");
    env::set_var("CXX", "g++-14");
    let gcc = capture(Command::new("gcc-14").arg("-dumpversion"))?;
    let gxx = capture(Command::new("g++-14").arg("-dumpversion"))?;
    ensure!(gcc == "14" && gxx == "14", "Expected GCC and G++ 14");
    run(Command::new("pkg-config").args(["--print-errors", "--exists", "sdl2", "gl"]))?;
    eprintln!(
        "Worker preflight: Bazel {}, GCC {gcc}, SDL2 and OpenGL",
        bazel.version
    );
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
    fn npm_ci_rejects_workspaces_and_shrinkwrap_before_cleanup() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        fs::create_dir_all(dir.join("app/node_modules")).unwrap();
        let keep = dir.join("app/node_modules/keep");
        fs::write(&keep, "source").unwrap();
        fs::write(dir.join("package-lock.json"), "{}").unwrap();
        fs::write(dir.join("package.json"), r#"{"workspaces":["app"]}"#).unwrap();
        assert!(install_dependencies(dir)
            .unwrap_err()
            .to_string()
            .contains("workspaces"));
        fs::write(dir.join("package.json"), "{}").unwrap();
        fs::write(dir.join("npm-shrinkwrap.json"), "{}").unwrap();
        assert!(install_dependencies(dir)
            .unwrap_err()
            .to_string()
            .contains("shrinkwrap"));
        assert_eq!(fs::read_to_string(keep).unwrap(), "source");
    }

    #[test]
    #[ignore = "requires Bazelisk and a cached release or network"]
    fn bazel_ignores_project_resolver_settings() {
        let dir = resolve_bazel(&Bazel::new("8.4.2").unwrap()).unwrap();
        let repo = tempfile::tempdir().unwrap();
        fs::write(repo.path().join("MODULE.bazel"), "").unwrap();
        fs::write(repo.path().join(".bazeliskrc"), "USE_BAZEL_VERSION=0.0.0").unwrap();
        assert_eq!(
            capture(
                Command::new("bazel")
                    .env("PATH", dir)
                    .current_dir(repo.path())
                    .arg("--version")
            )
            .unwrap(),
            "bazel 8.4.2"
        );
    }

    #[test]
    #[ignore = "requires pinned npm"]
    fn npm_ci_does_not_run_repository_or_git_dependency_scripts() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        capture(git(repo).args(["init", "-q"])).unwrap();
        fs::write(repo.join(".npmrc"), "allow-git=root\n").unwrap();
        let dep = repo.join("dep");
        fs::create_dir(&dep).unwrap();
        capture(git(&dep).args(["init", "-q"])).unwrap();
        fs::write(dep.join("package.json"),r#"{"name":"dep","version":"1.0.0","scripts":{"prepare":"exit 42","postinstall":"exit 42"}}"#).unwrap();
        capture(git(&dep).args(["add", "package.json"])).unwrap();
        capture(git(&dep).args([
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.org",
            "commit",
            "-qm",
            "fixture",
        ]))
        .unwrap();
        fs::write(repo.join(".gitignore"), "node_modules/\n").unwrap();
        fs::write(
            repo.join("package.json"),
            serde_json::json!({
                "name":"fixture","version":"1.0.0","scripts":{"prepare":"exit 42"},
                "dependencies":{"dep":format!("git+file://{}",dep.display())}
            })
            .to_string(),
        )
        .unwrap();
        run(Command::new("npm").current_dir(repo).args([
            "install",
            "--package-lock-only",
            "--ignore-scripts",
            "--no-audit",
            "--no-fund",
        ]))
        .unwrap();
        let version = match capture(Command::new("node").arg("--version")).unwrap() {
            v if v.starts_with("v22.") => NodeVersion::V22,
            _ => NodeVersion::V24,
        };
        provision_node(
            &Node {
                version,
                install: Some(Install::NpmCi),
            },
            repo,
        )
        .unwrap();
        assert!(repo.join("node_modules/dep/package.json").is_file());
    }
}
