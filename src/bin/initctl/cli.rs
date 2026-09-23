use std::path::PathBuf;

use clap::{Parser, Subcommand};
use init::api::service::ServiceName;

#[derive(Parser)]
pub struct Cli {
    #[arg(long, value_name = "PATH", default_value = "/run/init")]
    pub socket_path: PathBuf,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    Start {
        #[arg(long)]
        name: ServiceName,

        #[arg(trailing_var_arg = true, index = 1, required = true, num_args = 1.., value_hint = clap::ValueHint::CommandWithArguments)]
        command: Vec<String>,

        #[arg(long)]
        /// Amount of time before process has to terminate gracefully before being sent a SIGKILL.
        /// Measured in seconds.
        graceful_termination_period: Option<u64>,

        /// When set, allocates a pty for the service
        #[arg(long)]
        pty: bool,
    },
    Get {
        #[arg(long)]
        name: ServiceName,
    },
    Stop {
        #[arg(long)]
        name: ServiceName,
    },
    Attach {
        #[arg(long)]
        name: ServiceName,
    },
    Delete {
        #[arg()]
        name: ServiceName,
    },
}
