//! Resolve the host configuration once and provision only the worker-facing plan.
mod migrations;
mod rust_tools;
mod service_manifest;
mod tools;

use anyhow::{Context, Result};
use pipeline_core::{
    config::{Config, Migrations, Tools},
    process::{capture, git, sha},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

pub struct Plan {
    pub postgres: Option<runtime_manager::PostgresSpec>,
    pub environment: Environment,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Environment {
    tools: Tools,
    migrations: Option<Migrations>,
}

pub enum Ready {
    Tools,
    Database,
}

pub fn resolve(checkout: &Path, baseline: &str, submitted: Option<Config>) -> Result<Plan> {
    let mut spec = service_manifest::load(checkout, baseline, submitted)?;
    let migrations = spec.postgres.as_mut().and_then(|pg| pg.migrations.take());
    let postgres = spec.postgres.map(|pg| runtime_manager::PostgresSpec {
        database: pg.database,
        allow_create_database: pg.allow_create_database,
    });
    Ok(Plan {
        postgres,
        environment: Environment {
            tools: spec.tools,
            migrations,
        },
    })
}

impl Environment {
    pub fn validate(&self) -> Result<()> {
        if !self.tools.is_empty() {
            self.tools.validate()?;
        }
        if let Some(spec) = &self.migrations {
            spec.validate()?;
        }
        Ok(())
    }

    pub fn provision(
        self,
        checkout: &Path,
        mut ready: impl FnMut(Ready),
    ) -> Result<Option<tempfile::TempDir>> {
        self.validate()?;
        let installations = tools::provision(self.tools, checkout)
            .context("Worker tool provisioning failed before workload")?;
        ready(Ready::Tools);
        if let Some(spec) = self.migrations {
            migrations::provision(checkout, &spec)?;
            ready(Ready::Database);
        }
        Ok(installations)
    }
}
