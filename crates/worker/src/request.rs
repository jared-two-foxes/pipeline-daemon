//! Typed handoffs before and after checkout and environment resolution.
use environment_manager::Environment;
use execution_protocol::ExecutionRequest;
use pipeline_core::{
    config::Config,
    delivery::{DeliveryInput, Workload},
};
use serde::{Deserialize, Serialize};

pub type Submitted = ExecutionRequest<Option<Config>, Workload<DeliveryInput>>;
pub type Prepared = ExecutionRequest<Environment, Workload<Delivery>>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<pipeline_core::config::DeliveryPolicy>,
    pub input: DeliveryInput,
    pub design_model: String,
    pub implementation_model: String,
    pub review_model: Option<String>,
    pub baseline: String,
    pub branch: String,
}
