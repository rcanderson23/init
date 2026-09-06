use clap::Parser;
use std::error::Error;

mod cli;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let args = cli::Args::parse();
    init::server::serve(args.socket_path).await?;
    Ok(())
}
