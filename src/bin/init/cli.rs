use std::path::PathBuf;

use clap::Parser;

#[derive(Parser)]
#[command(version, about = "Init daemon and service supervisor")]
pub struct Args {
    #[arg(long, value_name = "PATH", default_value = "/run/init")]
    /// Path to create the socket.
    pub socket_path: PathBuf,
}
