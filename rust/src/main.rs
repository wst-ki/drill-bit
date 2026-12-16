use clap::Parser;
use drill_bit::cli::{run, Cli};

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let res = tokio::select! {
        r = run(cli) => r,
        _ = tokio::signal::ctrl_c() => {
            eprintln!("已中断；已完成分块保留在 .drill-parts，可重跑续传");
            std::process::exit(130);
        }
    };
    match res {
        Ok(code) => std::process::exit(code),
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(1);
        }
    }
}
