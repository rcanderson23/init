use std::path::PathBuf;

use clap::Parser;

#[derive(Parser)]
pub struct Args {
    #[arg(long, value_name = "PATH", default_value = "/run/init")]
    pub socket_path: PathBuf,
}
