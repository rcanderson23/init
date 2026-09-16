use std::fmt::Display;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Clone, Debug, Hash, Eq, PartialEq, Serialize, Deserialize)]
pub struct Service {
    pub metadata: Metadata,
    pub spec: ServiceSpec,
    #[serde(default)]
    pub status: ServiceStatus,
}

#[derive(Clone, Debug, Hash, Eq, PartialEq, Serialize, Deserialize)]
pub struct Metadata {
    pub name: ServiceName,
}

#[derive(Clone, Debug, Hash, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ServiceName(String);

impl Display for ServiceName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl TryFrom<String> for ServiceName {
    type Error = InvalidServiceName;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        s.parse()
    }
}

#[derive(Debug, Error)]
#[error(
    "service name must be 1-64 ASCII characters starting with letter or number \
        and contain only letters, numbers, '-' or '_'"
)]
pub struct InvalidServiceName;
impl FromStr for ServiceName {
    type Err = InvalidServiceName;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.is_empty() || s.len() > 64 {
            return Err(InvalidServiceName);
        }

        if !s.as_bytes()[0].is_ascii_alphanumeric() {
            return Err(InvalidServiceName);
        }

        if !s
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        {
            return Err(InvalidServiceName);
        }
        Ok(Self(s.to_owned()))
    }
}

impl ServiceName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Hash, Eq, PartialEq, Serialize, Deserialize, Default)]
pub struct ServiceSpec {
    pub command: String,
    pub args: Vec<String>,

    /// Amount of time before process has to terminate gracefully before being sent a SIGKILL.
    /// Measured in seconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graceful_termination_period: Option<u64>,

    /// Determines if a pty should be created for the service
    #[serde(default)]
    pub pty: bool,
}

#[derive(Clone, Debug, Hash, Eq, PartialEq, Serialize, Deserialize, Default)]
pub struct ServiceStatus {
    pub pid: Option<u32>,
    pub state: State,
}

#[derive(Clone, Debug, Hash, Eq, PartialEq, Serialize, Deserialize, Default)]
pub enum State {
    #[default]
    Unknown,
    Running,
    Stopped,
    Terminating,
    Terminated(Termination),
}

#[derive(Clone, Debug, Hash, Eq, PartialEq, Serialize, Deserialize)]
pub enum Termination {
    Exited { exit_code: i32 },
    Signaled { signal: i32 },
}
