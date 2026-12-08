mod cli;
mod proxy;

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    match cli::run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("goblin-mode: {error}");
            ExitCode::FAILURE
        }
    }
}
