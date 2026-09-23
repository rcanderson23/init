use std::error::Error;
use std::os::fd::AsRawFd;

use clap::Parser;
use init::api::service::{Metadata, Service, ServiceSpec, ServiceStatus};
use tokio::sync::mpsc;

mod attach;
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
        cli::Command::Delete { name } => {
            client.delete_service(name).await?;
        }
        cli::Command::Attach { name } => {
            let stdin = attach::StdinFd::new()?;
            let stdin_fd = stdin.as_raw_fd();
            let term_size = init::terminal::terminal_size(stdin.as_raw_fd())?;
            let (input_tx, input_rx) = mpsc::channel(128);
            let (output_tx, output_rx) = mpsc::channel(128);

            let guard = init::terminal::RawTermGuard::new(stdin_fd)?;

            let mut reattachable = false;
            let result = tokio::select! {
                result = attach::drive_terminal_io(stdin, input_tx.clone(), output_rx) => {
                    match result {
                        Ok(outcome) => {
                            if matches!(outcome, attach::AttachOutcome::Detach){
                                reattachable = true;
                            }
                            Ok(())
                        }
                        Err(e) => Err(Box::new(e) as Box<dyn Error + Send + Sync>),
                    }
                }
                result = client.attach(name.clone(), term_size, input_rx, output_tx) => {
                    result.map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)
                }
                result = attach::watch_sigwinch(input_tx.clone(), stdin_fd) => {
                    result.map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)
                }
            };

            drop(guard);
            attach::restore_terminal().await?;
            if reattachable {
                println!("\nRun 'initctl attach {}' to reattach.", name);
            }

            result?;
        }
    }
    Ok(())
}
