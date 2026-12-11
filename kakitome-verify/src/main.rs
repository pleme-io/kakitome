use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use kakitome::output::ObservationLine;
use kakitome_verify::config::VerifyConfig;

#[derive(Clone, Copy, ValueEnum)]
enum Emit {
    Ensaio,
    Observation,
    Report,
}

#[derive(Parser)]
#[command(name = "kakitome-verify", version, about = "Prove count-in == count-out per sink")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[arg(long, env = "KAKITOME_VERIFY_CONFIG")]
    config: Option<PathBuf>,
    #[arg(long, value_enum, default_value = "ensaio")]
    emit: Emit,
    #[arg(long)]
    standby: bool,
    #[arg(long, default_value_t = 3600)]
    standby_for_s: u64,
}

#[derive(Subcommand)]
enum Command {
    Drift {
        #[arg(long, env = "KAKITOME_DRIFT_CONFIG")]
        config: PathBuf,
    },
}

async fn drift(path: &std::path::Path) -> ExitCode {
    let cfg: kakitome_verify::drift::DriftConfig = match kakitome::config::load(path) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "config refused");
            return ExitCode::from(2);
        }
    };
    let report = kakitome_verify::drift::run(&cfg).await;
    let Ok(text) = serde_json::to_string(&report) else {
        return ExitCode::from(2);
    };
    if !print(&text) {
        return ExitCode::from(2);
    }
    ExitCode::from(report.outcome.exit_code())
}

fn print(s: &str) -> bool {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{s}").and_then(|()| out.flush()).is_ok()
}

async fn standby(cfg: &VerifyConfig, hold: Duration) -> ExitCode {
    let shutdown = tsunagu::ShutdownController::install();
    let mut token = shutdown.token();
    loop {
        let sealed = cfg
            .ledgers
            .iter()
            .all(|p| kakitome::ledger::seal_path(p).exists());
        if sealed {
            tracing::info!(seconds = hold.as_secs(), "every ledger is sealed; standing by for verification");
            tokio::select! {
                () = token.wait_ref() => {}
                () = tokio::time::sleep(hold) => {}
            }
            return ExitCode::SUCCESS;
        }
        tokio::select! {
            () = token.wait_ref() => return ExitCode::SUCCESS,
            () = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    if let Some(Command::Drift { config }) = &cli.command {
        return drift(config).await;
    }
    let Some(path) = &cli.config else {
        tracing::error!("--config (or KAKITOME_VERIFY_CONFIG) is required");
        return ExitCode::from(2);
    };
    let cfg: VerifyConfig = match kakitome::config::load(path) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "config refused");
            return ExitCode::from(2);
        }
    };
    if cli.standby {
        return standby(&cfg, Duration::from_secs(cli.standby_for_s)).await;
    }
    let verdict = match kakitome_verify::verify(&cfg).await {
        Ok(v) => v,
        Err(e) => {
            tracing::error!(error = %e, "unobserved (blind)");
            return ExitCode::from(2);
        }
    };
    let encoded = match cli.emit {
        Emit::Ensaio => serde_json::to_string(&verdict.ensaio),
        Emit::Observation => Ok(ObservationLine(&verdict.observation).to_string()),
        Emit::Report => serde_json::to_string_pretty(&verdict.report),
    };
    let Ok(text) = encoded else {
        return ExitCode::from(2);
    };
    match (print(&text), cli.emit, verdict.clean) {
        (false, _, _) => ExitCode::from(2),
        (true, Emit::Report, false) => ExitCode::from(1),
        (true, _, _) => ExitCode::SUCCESS,
    }
}
