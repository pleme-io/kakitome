use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use kakitome_load::config::LoadConfig;
use tsunagu::ShutdownController;

#[derive(Parser)]
#[command(name = "kakitome-load", version, about = "Numbered load with a receipt ledger")]
struct Cli {
    #[arg(long, env = "KAKITOME_LOAD_CONFIG")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    let cfg: LoadConfig = match kakitome::config::load(&cli.config) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "config refused");
            return ExitCode::from(2);
        }
    };
    let shutdown = ShutdownController::install();
    let code = match kakitome_load::execute(&cfg, &shutdown).await {
        Ok(summary) => {
            match serde_json::to_string(&summary) {
                Ok(s) => tracing::info!(summary = %s, "load finished, ledger sealed"),
                Err(e) => tracing::warn!(error = %e, "summary not encodable"),
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            tracing::error!(error = %e, "load failed");
            ExitCode::from(1)
        }
    };
    kakitome_load::linger(&cfg, &shutdown).await;
    code
}
