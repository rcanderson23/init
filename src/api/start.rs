use serde::{Deserialize, Serialize};

use crate::api::service::{ServiceName, ServiceSpec};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StartRequest {
    pub name: ServiceName,
    pub spec: ServiceSpec,
}
