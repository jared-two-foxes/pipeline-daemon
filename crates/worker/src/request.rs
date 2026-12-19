//! Typed handoffs before and after checkout and environment resolution.
use execution_protocol::ExecutionRequest;
use pipeline_core::{
    config::{Config, Migrations, Tools},
    delivery::{DeliveryInput, Workload},
};
use serde::{Deserialize, Serialize};

pub type Submitted = ExecutionRequest<Option<Config>, Workload<DeliveryInput>>;
pub type Prepared = ExecutionRequest<Environment, Workload<Delivery>>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Environment {
    pub tools: Tools,
    pub migrations: Option<Migrations>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    pub input: DeliveryInput,
    pub design_model: String,
    pub implementation_model: String,
    pub review_model: Option<String>,
    pub requirements: Option<String>,
    pub baseline: String,
    pub branch: String,
}
