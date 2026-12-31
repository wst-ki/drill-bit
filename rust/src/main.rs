use clap::Parser;
use drill_bit::cli::{run_interruptible, Cli};

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    match run_interruptible(cli).await {
        Ok(code) => std::process::exit(code),
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(1);
        }
    }
}
