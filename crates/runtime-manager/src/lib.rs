//! One bounded Docker invocation and its disposable dependencies.
mod postgres;
use anyhow::{ensure, Context, Result};
pub use postgres::managed_url;
use postgres::PostgresService;
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{Command, ExitStatus},
};

pub struct PostgresSpec {
    pub database: String,
    pub allow_create_database: bool,
}
pub struct Options<'a> {
    pub image: &'a str,
    pub identity: &'a str,
    pub timeout_seconds: u32,
    pub workspace: &'a Path,
    pub remove_env: &'a [&'a str],
    pub forward_env: &'a [&'a str],
    pub pause_exit: i32,
}

#[derive(PartialEq, Eq)]
enum Phase {
    Ready,
    Provisioning,
    WorkerStarted,
    WorkerExited,
}

#[must_use = "release the runtime before releasing the workspace"]
pub struct Runtime {
    directory: PathBuf,
    phase: Phase,
    service: Option<PostgresService>,
}
impl Runtime {
    pub fn new(directory: &Path) -> Self {
        Self {
            directory: directory.into(),
            phase: Phase::Ready,
            service: None,
        }
    }
    /// Resume teardown from host-only records. An uncertain worker without
    /// a valid container identity must retain the workspace.
    pub fn reconcile(directory: &Path) -> Result<()> {
        let cid = directory.join("cid");
        if cid.try_exists()? {
            ensure!(
                cid.symlink_metadata()?.is_file() && worker_removed(&cid),
                "Unconfirmed container removal"
            );
        } else {
            ensure!(
                !directory.join("launch").try_exists()?,
                "Missing container identity"
            );
        }
        let services = directory.join("services");
        if services.try_exists()? {
            ensure!(
                services.symlink_metadata()?.is_file(),
                "Invalid service record"
            );
            postgres::cleanup_record(&fs::read_to_string(&services)?)?;
        }
        Self::new(directory).release()
    }
    fn prepare_service(&mut self, spec: Option<PostgresSpec>) -> Result<()> {
        if let Some(spec) = spec {
            let service = PostgresService::new(spec)?;
            let (network, container) = service.names();
            fs::write(
                self.directory.join("services"),
                format!("network={network}\npostgres={container}\n"),
            )
            .context("Recording worker service resources")?;
            self.service.insert(service).start()?;
        }
        Ok(())
    }

    fn configure_worker(&self, command: &mut Command) {
        if let Some(service) = &self.service {
            service.configure_worker(command);
        }
    }

    fn clean_service(&mut self) -> Result<()> {
        if let Some(service) = &self.service {
            service.cleanup()?;
            self.service = None;
        }
        Ok(())
    }

    pub fn run(
        &mut self,
        options: Options<'_>,
        postgres: Option<PostgresSpec>,
        payload: &[u8],
    ) -> Result<ExitStatus> {
        ensure!(self.phase == Phase::Ready, "Runtime already started");
        self.phase = Phase::Provisioning;
        ensure!(
            !options.image.is_empty() && !options.image.starts_with('-'),
            "Invalid Docker image"
        );
        ensure!(
            (1..=86400).contains(&options.timeout_seconds),
            "Invalid runtime deadline"
        );
        let marker = std::env::var_os("PIPELINE_CANCEL_FILE").map(PathBuf::from);
        let cancelled = || marker.as_ref().is_some_and(|path| path.exists());
        ensure!(!cancelled(), "Cancelled before provisioning");
        self.prepare_service(postgres)?;
        ensure!(!cancelled(), "Cancelled before launch");
        let cid = self.directory.join("cid");
        let mut command = Command::new("timeout");
        command
            .args([
                "--foreground",
                "--kill-after=15s",
                &format!("{}s", options.timeout_seconds),
                "docker",
                "run",
                "--rm",
                "--cidfile",
            ])
            .arg(&cid)
            .args([
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                "--pids-limit=512",
                "--user",
                options.identity,
                "--env",
                "HOME=/tmp",
                "--env",
                "GIT_AUTHOR_NAME=Ticket Worker",
                "--env",
                "GIT_AUTHOR_EMAIL=ticket-worker@users.noreply.github.com",
                "--env",
                "GIT_COMMITTER_NAME=Ticket Worker",
                "--env",
                "GIT_COMMITTER_EMAIL=ticket-worker@users.noreply.github.com",
            ]);
        for name in options.remove_env {
            command.env_remove(name);
        }
        for &name in options.forward_env {
            if env::var_os(name).is_some() {
                command.args(["--env", name]);
            }
        }

        self.configure_worker(&mut command);
        command
            .arg("--interactive")
            .stdin(std::process::Stdio::piped());
        command.args([
            "--mount",
            &format!("type=bind,src={},dst=/job", options.workspace.display()),
            options.image,
            "invoke",
        ]);
        let launch = self.directory.join("launch");
        std::fs::File::create_new(&launch)?.sync_all()?;
        let mut child = command.spawn().context("Starting docker")?;
        self.phase = Phase::WorkerStarted;

        use std::io::Write;
        let sent = child
            .stdin
            .take()
            .expect("piped request")
            .write_all(payload);
        let status = loop {
            if let Some(status) = child.try_wait().context("Waiting for docker")? {
                break status;
            }
            if cancelled() && cid.is_file() && worker_removed(&cid) {
                // Removal stops the writer. Keep the lease until the client exits.
                let status = child.wait().context("Waiting for cancelled worker")?;
                self.phase = Phase::WorkerExited;
                break status;
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        };
        if status.success() || status.code() == Some(options.pause_exit) {
            self.phase = Phase::WorkerExited;
        }
        sent.context("Sending execution request")?;
        Ok(status)
    }

    pub fn release(mut self) -> Result<()> {
        let cid = self.directory.join("cid");
        ensure!(
            self.phase != Phase::WorkerStarted || worker_removed(&cid),
            "Could not confirm worker stopped"
        );
        self.clean_service()?;
        for path in [
            self.directory.join("launch"),
            cid,
            self.directory.join("services"),
        ] {
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}
fn worker_removed(cid: &Path) -> bool {
    let Ok(id) = fs::read_to_string(cid) else {
        return false;
    };
    let id = id.trim();
    if id.len() != 64 || !id.bytes().all(|c| c.is_ascii_hexdigit()) {
        return false;
    }
    if Command::new("timeout")
        .args(["--kill-after=5s", "30s", "docker"])
        .args(["rm", "-f", id])
        .output()
        .is_ok_and(|output| output.status.success())
    {
        return true;
    }
    // An attached --rm container can already be gone when cleanup runs.
    Command::new("timeout")
        .args(["--kill-after=5s", "30s", "docker"])
        .args([
            "ps",
            "--all",
            "--quiet",
            "--no-trunc",
            "--filter",
            &format!("id={id}"),
        ])
        .output()
        .is_ok_and(|output| output.status.success() && output.stdout.is_empty())
}

#[cfg(test)]
mod tests;
