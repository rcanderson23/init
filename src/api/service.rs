use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ServiceSpec {
    pub command: String,
    pub args: Vec<String>,
}
