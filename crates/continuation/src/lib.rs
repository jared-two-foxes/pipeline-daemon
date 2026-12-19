//! Decisions are numbered within a job. Random references bind retained context
//! to one answer even when a fresh queue reuses the same job number.
use anyhow::Context;
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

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

#[derive(Debug)]
pub enum AnswerError {
    Invalid(String),
    NotFound,
    NotAwaiting,
    Stale,
}

impl std::fmt::Display for AnswerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => f.write_str(message),
            Self::NotFound => f.write_str("No job has that ID"),
            Self::Stale => f.write_str("The outstanding question has changed"),
            Self::NotAwaiting => f.write_str("Only a job awaiting input can be answered"),
        }
    }
}

impl std::error::Error for AnswerError {}

const MAX_ANSWER_BYTES: usize = 8 * 1024;
pub fn validate_answer(text: &str) -> Result<&str> {
    let text = text.trim();
    if text.is_empty() {
        return Err(AnswerError::Invalid("Answer must not be empty".into()).into());
    }
    if text.len() > MAX_ANSWER_BYTES {
        return Err(
            AnswerError::Invalid(format!("Answer exceeds {MAX_ANSWER_BYTES} bytes")).into(),
        );
    }
    Ok(text)
}
impl Dispatch {
    pub fn validate(&self, legacy_answer: bool) -> Result<()> {
        let dispatch = self;
        let token = |value: &str| value.len() == 32 && value.bytes().all(|b| b.is_ascii_hexdigit());
        ensure!(
            if dispatch.pending.is_empty() {
                dispatch.nonce.is_empty()
            } else {
                token(&dispatch.nonce) && !legacy_answer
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

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Ledger(Vec<Decision>);
impl std::ops::Deref for Ledger {
    type Target = [Decision];
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl Ledger {
    pub fn request(&mut self, attempt: u64, question: Option<String>) {
        self.0.push(Decision {
            id: self.len() as u64 + 1,
            requested_at_attempt: Some(attempt),
            question,
            answer: None,
            reference: None,
            status: Status::Requested,
            consumed_at_attempt: None,
        });
    }
    pub fn import_legacy(&mut self, answer: String, archived: bool) {
        self.0.push(Decision {
            id: self.len() as u64 + 1,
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
    pub fn answer(&mut self, expected: Option<u64>, text: &str) -> Result<()> {
        let text = validate_answer(text)?;
        let decision = self
            .0
            .last_mut()
            .filter(|d| d.status == Status::Requested)
            .context("Missing outstanding question")?;
        if expected.is_some_and(|id| id != decision.id) {
            return Err(AnswerError::Stale.into());
        }
        decision.reference = Some(token()?);
        decision.answer = Some(text.to_owned());
        decision.status = Status::Pending;
        Ok(())
    }
    pub fn prepare(&mut self) -> Result<()> {
        for decision in &mut self.0 {
            if decision.status == Status::Pending && decision.reference.is_none() {
                decision.reference = Some(token()?);
            }
        }
        Ok(())
    }
    pub fn requested(&self) -> Option<&Decision> {
        self.0.last().filter(|d| d.status == Status::Requested)
    }

    pub fn pending_ids(&self) -> Vec<u64> {
        self.0
            .iter()
            .filter(|d| d.status == Status::Pending)
            .map(|d| d.id)
            .collect()
    }

    pub fn dispatch(&self) -> Result<Dispatch> {
        let pending = self.pending()?;
        let nonce = if pending.is_empty() {
            String::new()
        } else {
            token()?
        };
        Ok(Dispatch { pending, nonce })
    }
    pub fn pending(&self) -> Result<Vec<Pending>> {
        self.0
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

    pub fn consume(&mut self, ids: &[u64], attempt: u64) -> Result<()> {
        let mut seen = std::collections::HashSet::new();
        for id in ids {
            ensure!(
                seen.insert(*id)
                    && self.0.iter().any(|d| d.id == *id
                        && d.status == Status::Pending
                        && d.reference.is_some()),
                "Unknown or stale decision acknowledgement"
            );
        }
        for d in &mut self.0 {
            if seen.contains(&d.id) {
                d.status = Status::Consumed;
                d.consumed_at_attempt = Some(attempt);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_keep_answers_until_a_valid_acknowledgement() -> Result<()> {
        let mut ledger = Ledger::default();
        ledger.request(1, Some("Which fixture?".into()));
        assert!(ledger.answer(Some(2), "wrong").is_err());
        ledger.answer(Some(1), "fixture")?;
        let first = ledger.dispatch()?;
        let retry = ledger.dispatch()?;
        retry.validate(false)?;
        assert_ne!(first.nonce, retry.nonce);
        for ids in [[1, 999], [1, 1]] {
            assert!(ledger.consume(&ids, 2).is_err());
            assert_eq!(ledger.pending_ids(), vec![1]);
        }
        ledger.consume(&[1], 3)?;
        assert!(ledger.consume(&[1], 3).is_err());
        assert!(ledger.dispatch()?.pending.is_empty());
        Ok(())
    }
}
