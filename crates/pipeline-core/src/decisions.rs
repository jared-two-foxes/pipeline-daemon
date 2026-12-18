//! Decisions are numbered within a job. Random references bind retained context
//! to one answer even when a fresh queue reuses the same job number.
use crate::queue::{Job, State};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

pub const ACK_PREFIX: &str = "pipeline-decision-ack ";
pub fn token() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|_| anyhow::anyhow!("Cannot generate decision reference"))?;
    Ok(format!("{:032x}", u128::from_le_bytes(bytes)))
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Requested,
    Pending,
    Consumed,
    Archived,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Decision {
    pub id: u64,
    pub requested_at_attempt: Option<u64>,
    pub question: Option<String>,
    pub answer: Option<String>,
    pub reference: Option<String>,
    pub status: Status,
    pub consumed_at_attempt: Option<u64>,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Pending {
    pub id: u64,
    pub reference: String,
    pub question: Option<String>,
    pub answer: String,
}

#[derive(Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Dispatch {
    pub nonce: String,
    pub pending: Vec<Pending>,
}

impl Job {
    pub(crate) fn request_input(&mut self) {
        self.decisions.push(Decision {
            id: self.decisions.len() as u64 + 1,
            requested_at_attempt: Some(self.attempts),
            question: self.detail.clone(),
            answer: None,
            reference: None,
            status: Status::Requested,
            consumed_at_attempt: None,
        });
    }

    pub(crate) fn migrate_decisions(&mut self) {
        if let Some(answer) = self.legacy_answer.take() {
            let archived = matches!(self.state, State::Done | State::AwaitingReview);
            self.decisions.push(Decision {
                id: self.decisions.len() as u64 + 1,
                requested_at_attempt: None,
                question: None,
                answer: Some(answer),
                reference: None,
                status: if archived {
                    Status::Archived
                } else {
                    Status::Pending
                },
                consumed_at_attempt: None,
            });
        }
        if self.state == State::AwaitingInput && self.requested().is_none() {
            self.request_input();
        }
    }

    pub fn requested(&self) -> Option<&Decision> {
        self.decisions
            .last()
            .filter(|d| d.status == Status::Requested)
    }

    pub fn pending_ids(&self) -> Vec<u64> {
        self.decisions
            .iter()
            .filter(|d| d.status == Status::Pending)
            .map(|d| d.id)
            .collect()
    }

    pub fn pending(&self) -> Result<Vec<Pending>> {
        self.decisions
            .iter()
            .filter(|d| d.status == Status::Pending)
            .map(|d| {
                let (Some(reference), Some(answer)) = (&d.reference, &d.answer) else {
                    anyhow::bail!("Incomplete pending decision")
                };
                Ok(Pending {
                    id: d.id,
                    reference: reference.clone(),
                    answer: answer.clone(),
                    question: d.question.clone(),
                })
            })
            .collect()
    }

    pub(crate) fn consume(&mut self, ids: &[u64]) -> Result<()> {
        for id in ids {
            let decision = self
                .decisions
                .iter_mut()
                .find(|d| d.id == *id && d.status == Status::Pending);
            let Some(d) = decision else {
                anyhow::bail!("Unknown or stale decision acknowledgement")
            };
            ensure!(d.reference.is_some(), "Decision was never dispatched");
            d.status = Status::Consumed;
            d.consumed_at_attempt = Some(self.attempts);
        }
        Ok(())
    }
}
