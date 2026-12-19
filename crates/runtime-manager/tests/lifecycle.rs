//! Exercise the real timeout, command builder and cleanup with a local Docker double.
use runtime_manager::{Options, PostgresSpec, Runtime};
use std::{env, fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn runtime_release_order() {
    // Keep PATH changes isolated from the parallel test runner.
    if let Ok(mode) = env::var("RUNTIME_FIXTURE_MODE") {
        let root = env::current_dir().unwrap();
        let mut runtime = Runtime::new(&root);
        let result = runtime.run(
            Options {
                image: "fixture",
                identity: "1000:1000",
                workspace: &root,
                timeout_seconds: 5,
                remove_env: &[],
                forward_env: &[],
                pause_exit: 75,
            },
            Some(PostgresSpec {
                database: "test_db".into(),
                allow_create_database: false,
            }),
            b"request",
        );
        match mode.as_str() {
            "startup" => assert!(result.is_err()),
            "pause" => assert_eq!(result.unwrap().code(), Some(75)),
            _ => assert_eq!(result.unwrap().code(), Some(1)),
        }
        assert_eq!(runtime.release().is_err(), mode == "uncertain");
        return;
    }
    for (mode, events) in [
        ("startup", "network\ndatabase\nremove-network\n"),
        (
            "pause",
            "network\ndatabase\nworker\nremove-database\nremove-network\n",
        ),
        (
            "failure",
            "network\ndatabase\nworker\nremove-worker\nremove-database\nremove-network\n",
        ),
        ("uncertain", "network\ndatabase\nworker\nremove-worker\n"),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let docker = root.join("docker");
        fs::write(
            &docker,
            r#"#!/bin/sh
set -eu
case "$1 $2" in
'image inspect') ;;
'network create') test -s services; echo network >> events; touch network ;;
'run --detach') echo database >> events; test "$RUNTIME_FIXTURE_MODE" != startup; touch container ;;
'exec -i') cat >/dev/null ;;
'exec '*) ;;
'run --rm')
  test "$3" = --cidfile
  test -n "$DATABASE_URL"
  test "$(cat)" = request
  echo worker >> events
  printf '%064d' 1 > "$4"
  if test "$RUNTIME_FIXTURE_MODE" = pause; then exit 75; fi
  exit 1 ;;
'rm -f') echo remove-worker >> events; test "$RUNTIME_FIXTURE_MODE" != uncertain ;;
'ps --all') printf '%064d' 1 ;;
'container ls'|'network ls')
  case "$*" in *label=org.pipeline-daemon.worker-services=*) ;; *) exit 1 ;; esac
  if test -e "$1"; then printf '%064d' 2; fi ;;
'container rm') echo remove-database >> events; rm container ;;
'network rm') echo remove-network >> events; rm network ;;
*) exit 1 ;;
esac
"#,
        )
        .unwrap();
        fs::set_permissions(docker, fs::Permissions::from_mode(0o700)).unwrap();
        let status = Command::new(env::current_exe().unwrap())
            .args(["--exact", "runtime_release_order"])
            .current_dir(root)
            .env(
                "PATH",
                format!("{}:{}", root.display(), env::var("PATH").unwrap()),
            )
            .env("RUNTIME_FIXTURE_MODE", mode)
            .output()
            .unwrap();
        assert!(status.status.success(), "{mode}: {status:?}");
        assert_eq!(
            fs::read_to_string(root.join("events")).unwrap(),
            events,
            "{mode}"
        );
        for file in ["services", "cid", "network", "container"] {
            assert_eq!(
                root.join(file).exists(),
                mode == "uncertain",
                "{mode} {file}"
            );
        }
    }
}
