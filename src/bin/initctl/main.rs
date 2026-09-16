use std::error::Error;

use clap::Parser;
use init::api::service::{Metadata, Service, ServiceSpec, ServiceStatus};

mod cli;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let cli = cli::Cli::parse();
    let client = init::client::Client::new(cli.socket_path).await?;
    match cli.command {
        cli::Command::Start {
            name,
            command,
            graceful_termination_period,
            pty,
        } => {
            let mut args = command;
            let command = args.remove(0);

            let service = Service {
                metadata: Metadata { name },
                spec: ServiceSpec {
                    command,
                    args,
                    graceful_termination_period,
                    pty,
                },
                status: ServiceStatus::default(),
            };

            let resp = client.create_service(&service).await?;
            println!("{:?}", resp);
        }
        cli::Command::Get { name } => {
            let resp = client.get_service(name).await?;
            println!("{:?}", resp);
        }
        cli::Command::Stop { name } => {
            let resp = client.stop_service(name).await?;
            println!("{:?}", resp);
        }
    }
    Ok(())
}
