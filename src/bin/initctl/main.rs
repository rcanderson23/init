use std::error::Error;

use clap::Parser;
use init::api::service::ServiceSpec;

mod cli;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let cli = cli::Cli::parse();
    match cli.command {
        cli::Command::Start { name, command } => {
            let client = init::client::Client::new(cli.socket_path).await?;
            let mut args = command;
            let command = args.remove(0);

            let service = init::api::start::StartRequest {
                name,
                spec: ServiceSpec { command, args },
            };

            let resp = client.create_service(&service).await?;
            println!("{:?}", resp);
        }
    }
    Ok(())
}
