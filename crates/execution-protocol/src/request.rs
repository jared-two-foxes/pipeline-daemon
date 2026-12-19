//! One bounded JSON document on stdin. The caller supplies concrete payload types.
use crate::{Version, MAX_BYTES};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::io::{self, Read};

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct DispatchId(String);

impl DispatchId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for DispatchId {
    type Error = &'static str;
    fn try_from(id: String) -> Result<Self, Self::Error> {
        if id.len() == 32 && id.bytes().all(|c| c.is_ascii_hexdigit()) {
            Ok(Self(id))
        } else {
            Err("invalid dispatch ID")
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub repository: String,
    pub base: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionPolicy {
    pub timeout_seconds: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionRequest<E, W> {
    pub version: Version,
    pub dispatch_id: DispatchId,
    pub workspace: WorkspaceSpec,
    pub environment: E,
    pub workload: W,
    pub policy: ExecutionPolicy,
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "Invalid or unsupported execution request",
    )
}

impl<E, W> ExecutionRequest<E, W> {
    fn validate(&self) -> io::Result<()> {
        if self.workspace.id.as_ref().is_some_and(|id| {
            id.len() != 32 || !id.bytes().all(|b| b.is_ascii_hexdigit())
        })
            || self.workspace.repository.trim().is_empty()
            || self.workspace.base.trim().is_empty()
            || !(1..=86400).contains(&self.policy.timeout_seconds)
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn encode(&self) -> io::Result<Vec<u8>>
    where
        E: Serialize,
        W: Serialize,
    {
        self.validate()?;
        let payload = serde_json::to_vec(self).map_err(|_| invalid())?;
        if payload.len() as u64 > MAX_BYTES {
            return Err(invalid());
        }
        Ok(payload)
    }

    pub fn read(input: impl Read) -> io::Result<Self>
    where
        E: DeserializeOwned,
        W: DeserializeOwned,
    {
        let mut bytes = Vec::new();
        input.take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(invalid());
        }
        // Serde errors can contain answer text. Keep it out of logs.
        let request: Self = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        request.validate()?;
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    type Request = ExecutionRequest<(), String>;
    #[test]
    fn strict_request_round_trip() {
        let request = Request {
            version: Version::V1,
            dispatch_id: "b".repeat(32).try_into().unwrap(),
            workspace: WorkspaceSpec {
                id: None,
                repository: "owner/repo".into(),
                base: "main".into(),
            },
            environment: (),
            workload: "test".into(),
            policy: ExecutionPolicy { timeout_seconds: 1 },
        };
        let bytes = request.encode().unwrap();
        assert_eq!(Request::read(&bytes[..]).unwrap().encode().unwrap(), bytes);
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        for field in [
            "version",
            "dispatch_id",
            "credentials",
            "publish",
            "workload",
        ] {
            let mut bad = value.clone();
            bad[field] = serde_json::json!(["sensitive"]);
            let error = Request::read(&serde_json::to_vec(&bad).unwrap()[..])
                .err()
                .unwrap();
            assert!(!error.to_string().contains("sensitive"));
        }
        let mut bad = value;
        bad["policy"]["timeout_seconds"] = 0.into();
        assert!(Request::read(&serde_json::to_vec(&bad).unwrap()[..]).is_err());
        assert!(Request::read(io::repeat(b' ')).is_err());
    }
}
