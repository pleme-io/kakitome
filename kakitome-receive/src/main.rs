use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use kakitome_receive::config::ReceiveConfig;
use tsunagu::ShutdownController;

#[derive(Parser)]
#[command(name = "kakitome-receive", version, about = "Record every key a sink is handed")]
struct Cli {
    #[arg(long, env = "KAKITOME_RECEIVE_CONFIG")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    let cfg: ReceiveConfig = match kakitome::config::load(&cli.config) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "config refused");
            return ExitCode::from(2);
        }
    };
    let shutdown = ShutdownController::install();
    let running = match kakitome_receive::start(&cfg, shutdown.token()).await {
        Ok(r) => r,
        Err(e) => {
            tracing::error!(error = %e, "cannot start");
            return ExitCode::from(1);
        }
    };
    tracing::info!(http = %running.http, tcp = ?running.tcp, "receiving");
    match running.done.await {
        Ok(Ok(())) => ExitCode::SUCCESS,
        Ok(Err(e)) => {
            tracing::error!(error = %e, "receiver failed");
            ExitCode::from(1)
        }
        Err(e) => {
            tracing::error!(error = %e, "receiver task failed");
            ExitCode::from(1)
        }
    }
}
