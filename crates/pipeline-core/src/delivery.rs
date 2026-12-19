//! Delivery-specific payload shared by the ticket CLI and daemon.
use crate::decisions::Dispatch;
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Workload<T> {
    DeliveryPipeline(T),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryInput {
    pub source: String,
    pub ticket: String,
    pub requirements: crate::source::Requirements,
    pub decisions: Dispatch,
    pub answer: Option<String>,
    pub feedback: Option<String>,
}

impl DeliveryInput {
    pub fn validate(&self, repository: &str) -> Result<()> {
        crate::validate::validate_inputs(repository, &self.source, &self.ticket)?;
        let dispatch = &self.decisions;
        let token = |value: &str| value.len() == 32 && value.bytes().all(|b| b.is_ascii_hexdigit());
        ensure!(
            if dispatch.pending.is_empty() {
                dispatch.nonce.is_empty()
            } else {
                token(&dispatch.nonce) && self.answer.is_none()
            },
            "Invalid decision dispatch"
        );
        let mut ids = std::collections::HashSet::new();
        for decision in &dispatch.pending {
            ensure!(
                decision.id > 0
                    && ids.insert(decision.id)
                    && token(&decision.reference)
                    && !decision.answer.trim().is_empty(),
                "Invalid pending decision"
            );
        }
        Ok(())
    }
}

pub fn timeout() -> Result<u32> {
    let seconds = std::env::var("TICKET_WORKER_TIMEOUT")
        .unwrap_or_else(|_| "3600".into())
        .parse()?;
    ensure!(
        (1..=86400).contains(&seconds),
        "Timeout must be 1–86400 seconds"
    );
    Ok(seconds)
}
