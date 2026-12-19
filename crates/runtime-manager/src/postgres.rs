//! Bounded, supervisor-owned provisioning and disposal of PostgreSQL.

use crate::PostgresSpec;
use anyhow::{ensure, Context, Result};
use std::{
    io::Write,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const IMAGE: &str = "docker.io/library/postgres:16";
const LABEL: &str = "org.pipeline-daemon.worker-services";
const USER: &str = "pipeline_worker";
const HOST: &str = "postgres";

/// The caller records generated resource names before start, and calls cleanup
/// only after any attached worker has stopped. Never clean up on Drop here.
pub(crate) struct PostgresService {
    token: String,
    network: String,
    container: String,
    spec: PostgresSpec,
    admin_password: String,
    client_password: String,
}

// Defense in depth for direct worker invocations. Only the supervisor supplies
// this variable in managed runs. Disallow alternate hosts and query overrides.
pub fn managed_url(url: &str) -> bool {
    url.strip_prefix(&format!("postgresql://{USER}:"))
        .and_then(|rest| rest.split_once(&format!("@{HOST}:5432/")))
        .is_some_and(|(password, database)| {
            password.len() == 32
                && password.bytes().all(|b| b.is_ascii_hexdigit())
                && !database.is_empty()
                && database
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        })
}

fn random_hex() -> Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| {
        anyhow::anyhow!("Could not generate worker service identity or credentials")
    })?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn docker(timeout: &str) -> Command {
    let mut cmd = Command::new("timeout");
    cmd.args(["--kill-after=5s", timeout, "docker"])
        .stdin(Stdio::null());
    cmd
}

fn quiet(cmd: &mut Command) -> bool {
    cmd.stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

impl PostgresService {
    pub(crate) fn new(spec: PostgresSpec) -> Result<Self> {
        ensure!(
            !spec.database.is_empty()
                && spec.database.len() <= 63
                && spec
                    .database
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
            "Invalid database name"
        );
        let token = random_hex()?;
        Ok(Self {
            network: format!("pipeline-job-{token}"),
            container: format!("pipeline-db-{token}"),
            token,
            spec,
            admin_password: random_hex()?,
            client_password: random_hex()?,
        })
    }

    pub(crate) fn names(&self) -> (&str, &str) {
        (&self.network, &self.container)
    }

    pub(crate) fn start(&self) -> Result<()> {
        let label = format!("{LABEL}={}", self.token);
        if !quiet(docker("15s").args(["image", "inspect", IMAGE])) {
            ensure!(
                quiet(docker("180s").args(["pull", "--quiet", IMAGE])),
                "Could not fetch worker Postgres 16 image"
            );
        }
        ensure!(
            quiet(docker("30s").args([
                "network",
                "create",
                "--driver",
                "bridge",
                "--label",
                &label,
                &self.network
            ])),
            "Could not create worker service network {}",
            self.network
        );
        ensure!(
            quiet(
                docker("30s")
                    .args([
                        "run",
                        "--detach",
                        "--pull=never",
                        "--name",
                        &self.container,
                        "--label",
                        &label,
                        "--network",
                        &self.network,
                        "--network-alias",
                        HOST,
                        "--cpus",
                        "2",
                        "--memory",
                        "1g",
                        "--memory-swap",
                        "1g",
                        "--pids-limit",
                        "128",
                        "--tmpfs",
                        "/var/lib/postgresql/data:size=768m",
                        "--env",
                        "POSTGRES_PASSWORD",
                        "--env",
                        "POSTGRES_DB",
                        IMAGE,
                    ])
                    .env("POSTGRES_PASSWORD", &self.admin_password)
                    .env("POSTGRES_DB", &self.spec.database)
            ),
            "Could not start disposable Postgres container {}",
            self.container
        );

        // The entrypoint's temporary initialization server is socket-only. Wait for
        // the actual TCP listener, not that temporary server.
        let deadline = Instant::now() + Duration::from_secs(60);
        while !quiet(docker("4s").args([
            "exec",
            &self.container,
            "pg_isready",
            "-h",
            "127.0.0.1",
            "-t",
            "2",
        ])) {
            ensure!(
                Instant::now() < deadline,
                "Disposable Postgres {} did not become ready",
                self.container
            );
            thread::sleep(Duration::from_millis(300));
        }
        self.bootstrap_login()
    }

    fn bootstrap_login(&self) -> Result<()> {
        // The password is generated hex and the database is a validated identifier.
        // Send the SQL privately over stdin rather than exposing it in process argv.
        let createdb = if self.spec.allow_create_database {
            "CREATEDB"
        } else {
            "NOCREATEDB"
        };
        let sql = format!(
            "CREATE ROLE {USER} LOGIN NOSUPERUSER NOCREATEROLE {createdb} PASSWORD '{}';\nALTER DATABASE \"{}\" OWNER TO {USER};\n",
            self.client_password, self.spec.database,
        );
        let mut child = docker("20s")
            .args([
                "exec",
                "-i",
                "--user",
                "postgres",
                &self.container,
                "psql",
                "-X",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "postgres",
                "-d",
                "postgres",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("Starting disposable database role setup")?;
        let wrote = child
            .stdin
            .take()
            .context("Missing role setup input pipe")?
            .write_all(sql.as_bytes());
        let status = child
            .wait()
            .context("Waiting for disposable database role setup")?;
        ensure!(
            wrote.is_ok() && status.success(),
            "Could not configure disposable Postgres login"
        );
        Ok(())
    }

    pub(crate) fn configure_worker(&self, command: &mut Command) {
        // Docker's bare --env name reads the value from the CLI process environment.
        command
            .args(["--network", &self.network, "--env", "DATABASE_URL"])
            .env(
                "DATABASE_URL",
                format!(
                    "postgresql://{USER}:{}@{HOST}:5432/{}",
                    self.client_password, self.spec.database
                ),
            );
    }
}

pub(super) fn cleanup_record(record: &str) -> Result<()> {
    let token = record
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("network=pipeline-job-"))
        .unwrap_or("");
    ensure!(
        token.len() == 32
            && token.bytes().all(|b| b.is_ascii_hexdigit())
            && record == format!("network=pipeline-job-{token}\npostgres=pipeline-db-{token}\n"),
        "Invalid service ownership record"
    );
    Resources {
        token,
        network: &format!("pipeline-job-{token}"),
        container: &format!("pipeline-db-{token}"),
    }
    .cleanup()
}

impl PostgresService {
    #[cfg(test)]
    fn owned(&self, kind: &str, name: &str) -> Result<Vec<String>> {
        Resources {
            token: &self.token,
            network: &self.network,
            container: &self.container,
        }
        .owned(kind, name)
    }
    pub(crate) fn cleanup(&self) -> Result<()> {
        Resources {
            token: &self.token,
            network: &self.network,
            container: &self.container,
        }
        .cleanup()
    }
}
struct Resources<'a> {
    token: &'a str,
    network: &'a str,
    container: &'a str,
}
impl Resources<'_> {
    fn owned(&self, kind: &str, name: &str) -> Result<Vec<String>> {
        let mut command = docker("15s");
        command.args([kind, "ls"]);
        if kind == "container" {
            command.arg("--all");
        }
        let output = command
            .args([
                "--no-trunc",
                "--quiet",
                "--filter",
                &format!("name=^{name}$"),
                "--filter",
                &format!("label={LABEL}={}", self.token),
            ])
            .stderr(Stdio::null())
            .output()
            .context("Inspecting worker service resources")?;
        ensure!(
            output.status.success(),
            "Could not confirm Docker {kind} ownership for {name}"
        );
        let ids: Vec<_> = String::from_utf8(output.stdout)?
            .lines()
            .map(str::to_owned)
            .collect();
        ensure!(
            ids.iter()
                .all(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit())),
            "Invalid Docker resource identifier for {name}"
        );
        Ok(ids)
    }

    pub(crate) fn cleanup(&self) -> Result<()> {
        for id in self.owned("container", self.container)? {
            let _ = quiet(docker("30s").args(["container", "rm", "--force", "--volumes", &id]));
        }
        ensure!(
            self.owned("container", self.container)?.is_empty(),
            "Could not remove {}",
            self.container
        );
        for id in self.owned("network", self.network)? {
            let _ = quiet(docker("30s").args(["network", "rm", &id]));
        }
        ensure!(
            self.owned("network", self.network)?.is_empty(),
            "Could not remove {}",
            self.network
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(create: bool) -> PostgresSpec {
        PostgresSpec {
            database: "ordna_test".into(),
            allow_create_database: create,
        }
    }

    #[test]
    fn generated_credentials_are_attempt_local_and_not_in_argv() {
        let service = PostgresService::new(spec(false)).unwrap();
        let second = PostgresService::new(spec(false)).unwrap();
        assert_ne!(service.names(), second.names());
        assert_ne!(service.client_password, second.client_password);
        let mut cmd = docker("60s");
        service.configure_worker(&mut cmd);
        assert!(cmd.get_args().any(|arg| arg == "DATABASE_URL"));
        assert!(!cmd
            .get_args()
            .any(|arg| arg.to_string_lossy().contains(&service.client_password)));
        let url = cmd
            .get_envs()
            .find(|(key, _)| *key == "DATABASE_URL")
            .unwrap()
            .1
            .unwrap();
        let text = url.to_str().unwrap();
        assert!(managed_url(text));
        assert!(!managed_url(&text.replace("@postgres:", "@localhost:")));
        assert!(!managed_url(&format!("{text}?host=external")));
        assert!(url.to_string_lossy().contains(&service.client_password));
        assert!(!url.to_string_lossy().contains(&service.admin_password));
    }

    fn exercise(service: &PostgresService, expected_createdb: bool) -> Result<()> {
        service.start()?;
        ensure!(
            service.owned("container", &service.container)?.len() == 1,
            "Expected one owned container"
        );
        ensure!(
            service.owned("network", &service.network)?.len() == 1,
            "Expected one owned network"
        );
        let config = docker("15s")
            .args([
                "inspect",
                "--format",
                "{{json .HostConfig}}",
                &service.container,
            ])
            .output()?;
        ensure!(
            config.status.success(),
            "Could not inspect service container limits"
        );
        let config: serde_json::Value = serde_json::from_slice(&config.stdout)?;
        ensure!(
            config["Memory"] == 1_073_741_824_u64
                && config["MemorySwap"] == 1_073_741_824_u64
                && config["NanoCpus"] == 2_000_000_000_u64
                && config["PidsLimit"] == 128
                && config["Tmpfs"]["/var/lib/postgresql/data"] == "size=768m",
            "Docker did not apply the declared database resource limits"
        );
        let ports = docker("15s").args(["port", &service.container]).output()?;
        ensure!(
            ports.status.success() && ports.stdout.is_empty(),
            "Expected no published database ports"
        );
        let mut cmd = docker("45s");
        cmd.args(["run", "--rm", "--pull=never", "--entrypoint", "sh"]);
        service.configure_worker(&mut cmd);
        let output = cmd.args([IMAGE, "-ec", "exec psql -X -At -v ON_ERROR_STOP=1 \"$DATABASE_URL\" -c \"SELECT current_database(), current_user, rolsuper, rolcreatedb FROM pg_roles WHERE rolname = current_user\""]).output()?;
        ensure!(
            output.status.success(),
            "Disposable worker role could not query its database"
        );
        let expected = if expected_createdb {
            b"ordna_test|pipeline_worker|f|t\n"
        } else {
            b"ordna_test|pipeline_worker|f|f\n"
        };
        ensure!(
            output.stdout == expected,
            "Unexpected database role or privileges"
        );
        ensure!(
            service.start().is_err(),
            "A duplicate attempt network must not be accepted"
        );
        Ok(())
    }

    #[test]
    #[ignore = "requires the local Docker engine and Postgres 16 image"]
    fn docker_cleanup_waits_for_network_endpoints() -> Result<()> {
        let service = PostgresService::new(spec(false))?;
        let endpoint = format!("pipeline-test-endpoint-{}", service.token);
        let exercised = (|| -> Result<()> {
            service.start()?;
            ensure!(
                quiet(docker("30s").args([
                    "run",
                    "--detach",
                    "--pull=never",
                    "--name",
                    &endpoint,
                    "--network",
                    &service.network,
                    "--entrypoint",
                    "sleep",
                    IMAGE,
                    "120"
                ])),
                "Could not attach synthetic cleanup-test endpoint"
            );
            let failure = service
                .cleanup()
                .expect_err("A connected Docker endpoint must prevent network removal");
            ensure!(
                failure.to_string().contains(&service.network),
                "Cleanup error did not identify the retained network"
            );
            ensure!(
                service.owned("container", &service.container)?.is_empty(),
                "The database should be removed before the network"
            );
            ensure!(
                service.owned("network", &service.network)?.len() == 1,
                "Expected the same retained network"
            );
            Ok(())
        })();
        let _ = quiet(docker("30s").args(["container", "rm", "--force", &endpoint]));
        let cleanup = service.cleanup();
        exercised?;
        cleanup
    }

    #[test]
    #[ignore = "requires the local Docker engine and Postgres 16 image"]
    fn docker_lifecycle() {
        for create in [false, true] {
            let service = PostgresService::new(spec(create)).unwrap();
            let result = exercise(&service, create);
            let cleanup = service.cleanup();
            result.unwrap();
            cleanup.unwrap();
            service.cleanup().unwrap();
            assert!(service
                .owned("container", &service.container)
                .unwrap()
                .is_empty());
            assert!(service
                .owned("network", &service.network)
                .unwrap()
                .is_empty());
        }
    }
}
