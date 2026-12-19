//! Data shared by the supervisor, durable store, queue and publisher.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidationCheck {
    pub name: String,
    pub exit_code: i32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ValidationEvidence {
    pub ticket: String,
    pub branch: String,
    pub baseline: String,
    pub head: String,
    pub status: String,
    pub evidence: String,
    pub checks: Vec<ValidationCheck>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub id: String,
    pub dispatch_id: String,
    pub head: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct VerifiedArtifact {
    pub repository: String,
    pub base: String,
    pub dispatch_id: String,
    pub created_at: u64,
    pub validation: ValidationEvidence,
    pub bundle_sha256: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PublicationReceipt {
    pub artifact_id: String,
    pub number: u64,
    pub url: String,
    pub head: String,
}
