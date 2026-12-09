use std::path::PathBuf;

use clap::{Parser, Subcommand};
use init::api::service::ServiceName;

#[derive(Parser)]
#[command(about = "Utility for interacting with init API")]
pub struct Cli {
    #[arg(
        long,
        global = true,
        env = "INIT_SOCKET_PATH",
        value_name = "PATH",
        default_value = "/run/init"
    )]
    /// Path to the init socket
    pub socket_path: PathBuf,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Start a service.
    Start {
        #[arg(value_name = "NAME")]
        name: ServiceName,

        #[arg(trailing_var_arg = true, index = 2, required = true, num_args = 1.., value_hint = clap::ValueHint::CommandWithArguments)]
        command: Vec<String>,

        #[arg(long)]
        /// Amount of time before process has to terminate gracefully before being sent a SIGKILL.
        /// Measured in seconds.
        graceful_termination_period: Option<u64>,

        /// When set, allocates a pty for the service
        #[arg(long)]
        pty: bool,
    },

    /// Show a service's status
    Get {
        #[arg(value_name = "NAME")]
        name: ServiceName,
    },

    /// Stop a service.
    Stop {
        #[arg(value_name = "NAME")]
        name: ServiceName,
    },

    /// Attach to a service's PTY.
    Attach {
        #[arg(value_name = "NAME")]
        name: ServiceName,
    },

    /// Delete a service.
    Delete {
        #[arg(value_name = "NAME")]
        name: ServiceName,
    },
}
