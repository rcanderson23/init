use std::error::Error;

use clap::Parser;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

mod cli;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let args = cli::Args::parse();
    setup_subscriber();
    let (manager_handle, manager) = init::services::manager::Manager::start()?;
    tokio::select! {
        result = init::server::serve(args.socket_path, manager_handle) => {
            result?
        }
        result = manager => {
            result??
        }
    }
    Ok(())
}

fn setup_subscriber() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "init=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();
}
