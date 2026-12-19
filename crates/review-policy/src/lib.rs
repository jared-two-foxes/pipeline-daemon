//! Decide which review items can request a revision within one poll.
use std::collections::{HashMap, HashSet};

pub struct Feedback {
    pub key: String,
    pub author: String,
    pub at: String,
    pub text: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Decision {
    Handled,
    OwnComment,
    NoChange,
    NoWriteAccess,
    Request(String),
}

pub struct Assessment {
    pub key: String,
    pub author: String,
    pub at: String,
    pub decision: Decision,
}

pub struct Poll {
    login: String,
    permissions: HashMap<(String, String), bool>,
}

impl Poll {
    pub fn new(login: String) -> Self {
        Self {
            login,
            permissions: HashMap::new(),
        }
    }

    /// Handled keys are local to one pull request. A lookup error aborts
    /// the batch so the caller can retry without marking any items handled.
    pub fn assess<E>(
        &mut self,
        repository: &str,
        handled: &[String],
        items: Vec<Feedback>,
        mut can_write: impl FnMut(&str, &str) -> Result<bool, E>,
    ) -> Result<Vec<Assessment>, E> {
        let mut seen: HashSet<_> = handled.iter().cloned().collect();
        let mut results = Vec::with_capacity(items.len());
        for Feedback {
            key,
            author,
            at,
            text,
        } in items
        {
            let decision = if !seen.insert(key.clone()) {
                Decision::Handled
            } else if author.eq_ignore_ascii_case(&self.login) {
                Decision::OwnComment
            } else if let Some(text) = text.filter(|s| !s.trim().is_empty()) {
                let allowed = if author.trim().is_empty() {
                    false
                } else {
                    match self
                        .permissions
                        .entry((repository.to_owned(), author.clone()))
                    {
                        std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            *entry.insert(can_write(repository, &author)?)
                        }
                    }
                };
                if allowed {
                    Decision::Request(text)
                } else {
                    Decision::NoWriteAccess
                }
            } else {
                Decision::NoChange
            };
            results.push(Assessment {
                key,
                author,
                at,
                decision,
            });
        }
        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(key: &str, author: &str, text: Option<&str>) -> Feedback {
        Feedback {
            key: key.into(),
            author: author.into(),
            at: String::new(),
            text: text.map(String::from),
        }
    }

    #[test]
    fn checks_only_actionable_feedback_and_preserves_order() {
        let mut poll = Poll::new("daemon".into());
        let mut calls = 0;
        let items = vec![
            item("old", "ann", Some("old")),
            item("own", "Daemon", Some("own")),
            item("approval", "bob", None),
            item("deleted", "", Some("change")),
            item("one", "ann", Some("first")),
            item("one", "ann", Some("duplicate")),
            item("two", "ann", Some("second")),
        ];
        let results = poll
            .assess("repo", &["old".into()], items, |repo, login| {
                assert_eq!((repo, login), ("repo", "ann"));
                calls += 1;
                Ok::<_, ()>(true)
            })
            .unwrap();
        assert_eq!(calls, 1);
        use Decision::*;
        assert_eq!(
            results.into_iter().map(|r| r.decision).collect::<Vec<_>>(),
            [
                Handled,
                OwnComment,
                NoChange,
                NoWriteAccess,
                Request("first".into()),
                Handled,
                Request("second".into())
            ]
        );
    }

    #[test]
    fn permission_lookup_failures_are_retryable() {
        let mut poll = Poll::new("daemon".into());
        let items = || vec![item("one", "ann", Some("change"))];
        assert!(poll
            .assess("repo", &[], items(), |_, _| Err("offline"))
            .is_err());
        let results = poll
            .assess("repo", &[], items(), |_, _| Ok::<_, ()>(false))
            .unwrap();
        assert_eq!(results[0].decision, Decision::NoWriteAccess);
    }
}
