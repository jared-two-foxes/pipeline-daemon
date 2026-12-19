use super::*;
fn service_lock(path: PathBuf) -> Runtime {
    fs::create_dir(&path).unwrap();
    Runtime::new(&path)
}

#[test]
fn no_manifest_leaves_worker_unmanaged() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("job.lock");
    let mut lock = service_lock(path.clone());
    lock.prepare_service(None).unwrap();
    let mut command = Command::new("docker");
    command.arg("run");
    lock.configure_worker(&mut command);
    assert_eq!(command.get_args().count(), 1);
    assert_eq!(command.get_envs().count(), 0);
    assert!(!path.join("services").exists());
    lock.release().unwrap();
    assert!(path.is_dir());
}

#[test]
fn retains_ownership_when_worker_stop_is_uncertain() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("job.lock");
    let mut lock = service_lock(path.clone());
    fs::write(path.join("services"), "network=fixture\npostgres=fixture\n").unwrap();
    lock.phase = Phase::WorkerStarted;
    assert!(lock.release().is_err());
    assert!(path.join("services").is_file());
}

#[test]
#[ignore = "requires the local Docker engine and Postgres 16 image"]
fn docker_dispatch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("job.lock");
    let mut lock = service_lock(path.clone());
    let exercise = (|| -> Result<(String, String)> {
        lock.prepare_service(Some(PostgresSpec {
            database: "dispatch_test".into(),
            allow_create_database: false,
        }))?;
        let lease = fs::read_to_string(path.join("services"))?;
        let service = lock.service.as_ref().context("No service was recorded")?;
        let (network, container) = service.names();
        let (network, container) = (network.to_owned(), container.to_owned());
        ensure!(
            lease == format!("network={network}\npostgres={container}\n"),
            "Expected non-secret ownership record"
        );
        let mut client = Command::new("timeout");
        client.args(["45s", "docker", "run", "--rm", "--entrypoint", "sh"]);
        lock.configure_worker(&mut client);
        // Synthetic worker verifies the generated URL, then uses the real input pause code.
        let output = client.args(["docker.io/library/postgres:16", "-ec",
        "psql -X -At -v ON_ERROR_STOP=1 \"$DATABASE_URL\" -c 'SELECT current_database()'; exit 75"])
        .output()?;
        ensure!(
            output.status.code() == Some(75),
            "Expected pause, got {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        ensure!(
            output.stdout == b"dispatch_test\n",
            "Worker-side database connection did not work"
        );
        Ok((network, container))
    })();
    let cleanup = lock.release();
    let (network, container) = exercise?;
    cleanup?;
    ensure!(
        !path.join("services").exists(),
        "Service lease was not released"
    );
    for (kind, name) in [("network", network), ("container", container)] {
        let mut check = Command::new("docker");
        check.args([kind, "ls"]);
        if kind == "container" {
            check.arg("--all");
        }
        check.args(["--quiet", "--filter", &format!("name=^{name}$")]);
        let result = check.output()?;
        ensure!(
            result.status.success() && result.stdout.is_empty(),
            "The job left a Docker {kind} behind"
        );
    }
    Ok(())
}
