use serde::{Deserialize, Serialize};

use crate::api::service::ServiceSpec;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StartRequest {
    pub name: String,
    pub spec: ServiceSpec,
}
