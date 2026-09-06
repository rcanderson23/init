use clap::Parser;
use std::path::PathBuf;

#[derive(Parser)]
pub struct Args {
    #[arg(long, value_name = "PATH", default_value = "/run/init")]
    pub socket_path: PathBuf,
}
