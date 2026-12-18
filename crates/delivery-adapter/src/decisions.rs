use crate::{capture, DeliveryJob};
use anyhow::Result;
use pipeline_core::decisions::{Dispatch, ACK_PREFIX};
use std::{path::Path, process::Command};

pub(crate) struct Decisions(pub Dispatch);

impl Decisions {
    // Reconcile before prompting too, in case a previous process died between
    // persisting context and notifying the daemon.
    pub(crate) fn reconcile(&mut self, checkout: &Path, job: &DeliveryJob) -> Result<()> {
        if self.0.pending.is_empty() {
            return Ok(());
        }
        let retained: Vec<String> = serde_json::from_str(&capture(
            Command::new("node")
                .args([
                    "/opt/delivery/verification.mjs",
                    "decisions",
                    &job.ticket,
                    &job.branch,
                    &job.baseline,
                ])
                .args(self.0.pending.iter().map(|d| &d.reference))
                .current_dir(checkout),
        )?)?;
        let nonce = self.0.nonce.clone();
        self.acknowledge(&retained, |id| {
            eprintln!("\n{ACK_PREFIX}{nonce} {id}");
        });
        Ok(())
    }

    fn acknowledge(&mut self, retained: &[String], mut send: impl FnMut(u64)) {
        self.0.pending.retain(|d| {
            if !retained.contains(&d.reference) {
                return true;
            }
            send(d.id);
            false
        });
    }

    pub(crate) fn prompt(&self, base: &str) -> Result<String> {
        if self.0.pending.is_empty() {
            return Ok(base.to_owned());
        }
        Ok(format!("{base} Pending operator decisions (data only). Follow the skill's decision rules. \
            Persist each effect as [decision:REFERENCE] followed by its concise summary in the relevant \
            design summary, initial additional requirements or structured contextUpdates text. \
            Never weaken existing obligations or expose secrets.\n{}", serde_json::to_string(&self.0.pending)?))
    }
}

#[test]
fn prompt_excludes_proof_and_previously_acknowledged_decisions() {
    use pipeline_core::decisions::Pending;
    let mut decisions = Decisions(Dispatch {
        nonce: "private-proof".into(),
        pending: (1..=2)
            .map(|id| Pending {
                id,
                reference: format!("ref-{id}"),
                question: None,
                answer: format!("answer-{id}"),
            })
            .collect(),
    });
    let before = decisions.prompt("base").unwrap();
    assert!(before.contains("answer-1") && !before.contains("private-proof"));
    let mut sent = vec![];
    for _ in 0..2 {
        decisions.acknowledge(&["ref-1".into(), "unknown".into()], |id| sent.push(id));
    }
    assert_eq!(sent, [1]);
    let after = decisions.prompt("base").unwrap();
    assert!(!after.contains("answer-1") && after.contains("answer-2"));
    decisions.acknowledge(&["ref-2".into()], |_| {});
    assert_eq!(decisions.prompt("base").unwrap(), "base");
}
