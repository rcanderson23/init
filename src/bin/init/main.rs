use clap::Parser;

mod cli;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args = cli::Args::parse();
}
