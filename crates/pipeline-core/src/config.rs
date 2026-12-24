//! Shared submission and repository worker configuration. No host paths in queue data.
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use yaml_rust2::{
    parser::{Event, Parser},
    scanner::TScalarStyle,
};
pub const MAX_BYTES: usize = 8 * 1024;
// RESERVED_KEYWORD entries in PostgreSQL 16 src/include/parser/kwlist.h.
const RESERVED_WORDS: &str = "all analyse analyze and any array as asc asymmetric both case cast \
    check collate column constraint create current_catalog current_date current_role current_time \
    current_timestamp current_user default deferrable desc distinct do else end except false fetch \
    for foreign from grant group having in initially intersect into lateral leading limit localtime \
    localtimestamp not null offset on only or order placing primary references returning select \
    session_user some symmetric system_user table then to trailing true union unique user using \
    variadic when where window with";

// Serde also accepts positional sequences for structs. Require named fields
// at each configuration boundary, retaining duplicate-key checks.
fn object<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<T, D::Error> {
    struct Object<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Object<T> {
        type Value = T;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a configuration object")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }
    d.deserialize_map(Object(std::marker::PhantomData))
}

/// Omission selects the default. An explicit value must be an object.
pub fn optional_object<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    object(d).map(Some)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresSpec {
    pub database: String,
    pub allow_create_database: bool,
    pub migrations: Option<Migrations>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Migrations {
    pub provider: String,
    pub directory: String,
    pub timeout_seconds: u64,
}

impl Migrations {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.provider == "sqlx", "Expected sqlx migration provider");
        ensure!(
            (1..=600).contains(&self.timeout_seconds),
            "Migration timeout must be 1 to 600 seconds"
        );
        ensure!(
            self.directory.split('/').all(|part| {
                !matches!(part, "" | "." | "..")
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            }),
            "Invalid relative migration directory"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u64,
    #[serde(
        default,
        deserialize_with = "optional_object",
        skip_serializing_if = "Option::is_none"
    )]
    services: Option<Services>,
    #[serde(
        default,
        deserialize_with = "optional_object",
        skip_serializing_if = "Option::is_none"
    )]
    tools: Option<Tools>,
    #[serde(default, deserialize_with = "optional_object", skip_serializing_if = "Option::is_none")]
    delivery: Option<DeliveryPolicy>,
}

/// Operator-supplied execution settings. The pipeline owns their interpretation.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DeliveryPolicy {
    build_command: Vec<String>,
    test_command: Vec<String>,
    test_success_pattern: String,
    default_branch: String,
    protected_branches: Vec<String>,
    approval: String,
    max_retries: u16,
    max_recoveries: u16,
}

impl DeliveryPolicy {
    fn validate(&self) -> Result<()> {
        let valid = |s: &str| !s.trim().is_empty() && !s.contains('\0');
        let branch = |s: &String| valid(s) && s.trim() == s;
        for command in [&self.build_command, &self.test_command] {
            ensure!(command.first().is_some_and(|s| valid(s))
                && command.len() <= 64
                && command.iter().all(|s| !s.is_empty() && s.encode_utf16().count() <= 8192 && !s.contains('\0')), "Invalid delivery command");
        }
        ensure!(valid(&self.test_success_pattern) && self.test_success_pattern.encode_utf16().count() <= 512
            && branch(&self.default_branch)
            && self.protected_branches.iter().all(branch)
            && self.approval == "required", "Invalid delivery policy");
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WorkerSpec {
    pub postgres: Option<PostgresSpec>,
    pub tools: Tools,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Services {
    #[serde(deserialize_with = "object")]
    postgres: Postgres,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Postgres {
    r#type: String,
    version: u64,
    database: String,
    #[serde(default)]
    allow_create_database: bool,
    #[serde(
        default,
        deserialize_with = "optional_object",
        skip_serializing_if = "Option::is_none"
    )]
    migrations: Option<Migrations>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Tools {
    #[serde(
        default,
        deserialize_with = "optional_object",
        skip_serializing_if = "Option::is_none"
    )]
    pub rust: Option<RustSpec>,
    #[serde(
        default,
        deserialize_with = "optional_object",
        skip_serializing_if = "Option::is_none"
    )]
    pub bazel: Option<Bazel>,
    #[serde(
        default,
        deserialize_with = "optional_object",
        skip_serializing_if = "Option::is_none"
    )]
    pub node: Option<Node>,
}

impl Tools {
    pub fn is_empty(&self) -> bool {
        self.rust.is_none() && self.bazel.is_none() && self.node.is_none()
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(!self.is_empty(), "Specify at least one worker tool");
        if let Some(rust) = &self.rust {
            rust.validate()?;
        }
        if let Some(bazel) = &self.bazel {
            bazel.validate()?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub version: NodeVersion,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub install: Option<Install>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub enum NodeVersion {
    #[serde(rename = "22")]
    V22,
    #[serde(rename = "24")]
    V24,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub enum Install {
    #[serde(rename = "npm-ci")]
    NpmCi,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Bazel {
    pub version: String,
}

impl Bazel {
    pub fn new(version: &str) -> Result<Self> {
        let spec = Self {
            version: version.into(),
        };
        spec.validate()?;
        Ok(spec)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.version.split('.').count() == 3
                && self.version.split('.').all(|part| !part.is_empty()
                    && part.len() <= 4
                    && part.bytes().all(|c| c.is_ascii_digit())),
            "Bazel requires an exact numeric release such as 8.4.2"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Component {
    Rustfmt,
    Clippy,
}

impl Component {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Rustfmt => "rustfmt",
            Self::Clippy => "clippy",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RustSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    #[serde(default)]
    pub components: BTreeSet<Component>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ToolchainFile {
    toolchain: Toolchain,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Toolchain {
    channel: String,
    #[serde(default)]
    components: BTreeSet<Component>,
    profile: Option<String>,
}

impl RustSpec {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.version.is_some() || !self.components.is_empty(),
            "Specify a Rust version or components"
        );
        let channel = self.channel();
        let numeric = channel.split('.').all(|part| {
            !part.is_empty() && part.len() <= 4 && part.bytes().all(|b| b.is_ascii_digit())
        }) && matches!(channel.split('.').count(), 2 | 3);
        ensure!(
            numeric || matches!(channel, "stable" | "nightly" | "beta"),
            "Expected a numeric Rust version, stable, beta or nightly"
        );
        Ok(())
    }

    pub fn from_toolchain(text: &str, request: Option<Self>) -> Result<Self> {
        let ToolchainFile { toolchain } = toml::from_str(text).map_err(|_| {
            anyhow::anyhow!("Invalid or unsupported rust-toolchain.toml (see README)")
        })?;
        ensure!(
            matches!(
                toolchain.profile.as_deref(),
                None | Some("minimal" | "default")
            ),
            "Unsupported Rust toolchain profile"
        );
        let mut spec = Self {
            version: Some(toolchain.channel),
            components: toolchain.components,
        };
        // The default rustup profile includes both tools even if the list omits them.
        if toolchain.profile.as_deref() != Some("minimal") {
            spec.components
                .extend([Component::Rustfmt, Component::Clippy]);
        }
        if let Some(request) = request {
            ensure!(
                request.version.is_none() || request.version == spec.version,
                "Conflicting Rust versions in worker config and rust-toolchain.toml"
            );
            spec.components.extend(request.components);
        }
        spec.validate()?;
        Ok(spec)
    }

    pub fn channel(&self) -> &str {
        self.version.as_deref().unwrap_or("stable")
    }
}
fn next(parser: &mut Parser<impl Iterator<Item = char>>) -> Result<Event> {
    parser
        .next_token()
        .map(|(event, _)| event)
        .map_err(|_| anyhow::anyhow!("Invalid YAML in worker config"))
}

// Accept shallow maps, scalars and flat lists of simple strings. Reject YAML aliases, tags and
// anchors before any expansion, as well as duplicate keys and extra documents.
fn mapping(parser: &mut Parser<impl Iterator<Item = char>>, depth: u8) -> Result<Value> {
    ensure!(depth <= 4, "Unexpected nesting in worker config");
    let mut map = Map::new();
    loop {
        let key = match next(parser)? {
            Event::MappingEnd => return Ok(Value::Object(map)),
            Event::Scalar(key, _, 0, None) => key,
            _ => bail!("Expected a simple mapping in worker config"),
        };
        ensure!(!map.contains_key(&key), "Duplicate key in worker config");
        let value = match next(parser)? {
            Event::MappingStart(0, None) => mapping(parser, depth + 1)?,
            Event::SequenceStart(0, None) if matches!(key.as_str(), "components" | "buildCommand" | "testCommand" | "protectedBranches") => {
                let mut items = Vec::new();
                loop {
                    match next(parser)? {
                        Event::SequenceEnd => break,
                        Event::Scalar(item, _, 0, None) => items.push(Value::String(item)),
                        _ => bail!("Expected a simple list in worker config"),
                    }
                }
                Value::Array(items)
            }
            Event::Scalar(value, style, 0, None) => {
                if style == TScalarStyle::Plain {
                    match value.as_str() {
                        "true" => Value::Bool(true),
                        "false" => Value::Bool(false),
                        _ if matches!(key.as_str(), "timeout_seconds" | "maxRetries" | "maxRecoveries") => {
                            Value::from(value.parse::<u64>().context("Invalid numeric setting")?)
                        }
                        "1" => Value::from(1),
                        "16" => Value::from(16),
                        _ => Value::String(value),
                    }
                } else {
                    Value::String(value)
                }
            }
            _ => bail!("Unsupported YAML value in worker config"),
        };
        map.insert(key, value);
    }
}

pub fn parse(text: &str) -> Result<Config> {
    ensure!(
        text.len() <= MAX_BYTES,
        "Worker config exceeds {MAX_BYTES} bytes"
    );
    ensure!(
        !text
            .trim_start_matches('\u{feff}')
            .lines()
            .any(|line| line.starts_with('%')),
        "YAML directives are not supported in worker config"
    );
    let mut parser = Parser::new_from_str(text);
    ensure!(
        next(&mut parser)? == Event::StreamStart
            && next(&mut parser)? == Event::DocumentStart
            && next(&mut parser)? == Event::MappingStart(0, None),
        "Expected one mapping in worker config"
    );
    let value = mapping(&mut parser, 1)?;
    ensure!(
        next(&mut parser)? == Event::DocumentEnd && next(&mut parser)? == Event::StreamEnd,
        "Expected one document in worker config"
    );
    serde_json::from_value(value).map_err(|_| anyhow::anyhow!("Invalid worker config (see README)"))
}

/// Only validated, declarative settings cross the queue and supervisor boundaries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Manifest")]
pub struct Config(Manifest);

impl TryFrom<Manifest> for Config {
    type Error = anyhow::Error;

    fn try_from(manifest: Manifest) -> Result<Self> {
        ensure!(
            manifest.version == 1 && (manifest.services.is_some() || manifest.tools.is_some() || manifest.delivery.is_some()),
            "Worker config requires version 1 and services, tools or delivery"
        );
        if let Some(services) = &manifest.services {
            validate_postgres(&services.postgres)?;
        }
        if let Some(tools) = &manifest.tools {
            tools.validate()?;
        }
        if let Some(policy) = &manifest.delivery {
            policy.validate()?;
        }
        Ok(Self(manifest))
    }
}

impl Config {
    pub fn delivery(&self) -> Option<&DeliveryPolicy> {
        self.0.delivery.as_ref()
    }

    pub fn into_spec(self) -> WorkerSpec {
        WorkerSpec {
            postgres: self.0.services.map(|s| PostgresSpec {
                database: s.postgres.database,
                allow_create_database: s.postgres.allow_create_database,
                migrations: s.postgres.migrations,
            }),
            tools: self.0.tools.unwrap_or_default(),
        }
    }

    pub fn read(path: &std::path::Path) -> Result<Self> {
        if path == std::path::Path::new("-") {
            return Self::from_reader(std::io::stdin().lock());
        }
        let file = std::fs::File::open(path).context("Opening worker config")?;
        ensure!(
            file.metadata()?.is_file(),
            "Expected a regular worker config file"
        );
        Self::from_reader(file)
    }

    fn from_reader(reader: impl std::io::Read) -> Result<Self> {
        use std::io::Read;
        let mut text = String::new();
        reader
            .take(MAX_BYTES as u64 + 1)
            .read_to_string(&mut text)?;
        parse(&text)
    }
}

fn validate_postgres(postgres: &Postgres) -> Result<()> {
    ensure!(
        postgres.r#type == "postgres" && postgres.version == 16,
        "worker config requires version 1 and a Postgres 16 service"
    );
    if let Some(migrations) = &postgres.migrations {
        migrations.validate()?;
    }
    let database = &postgres.database;
    ensure!(
        database.len() <= 63
            && database.starts_with(|c: char| c.is_ascii_lowercase())
            && database
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            && !matches!(database.as_str(), "postgres" | "template0" | "template1")
            && !RESERVED_WORDS
                .split_ascii_whitespace()
                .any(|keyword| keyword == database),
        "Invalid or reserved database name in worker config"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_positional_settings_on_both_submission_paths() {
        for text in [
            r#"{"version":1,"tools":{"node":["22","npm-ci"]}}"#,
            r#"{"version":1,"tools":{"bazel":["8.4.2"]}}"#,
            r#"{"version":1,"tools":{"rust":["1.100.1",["rustfmt"]]}}"#,
            r#"{"version":1,"services":{"postgres":["postgres",16,"app",false]}}"#,
        ] {
            assert!(serde_json::from_str::<Config>(text).is_err());
            assert!(parse(text).is_err());
        }
    }

    #[test]
    fn reject_misplaced_toolchain_profile() {
        assert!(RustSpec::from_toolchain(
            "profile = 'minimal'\n[toolchain]\nchannel = '1.100.1'",
            None
        )
        .is_err());
    }
}
