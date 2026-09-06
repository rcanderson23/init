use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Status {
    pub pid: Option<libc::pid_t>,
    pub state: State,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum State {
    Starting,
    Running,
    Stopped,
    Terminated,
}
