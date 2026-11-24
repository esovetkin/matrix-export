mod archive;
mod auth;
mod export;
mod matrix;

use std::{
    path::PathBuf,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use clap::Parser;
use matrix_sdk::ruma::OwnedUserId;

#[derive(Parser)]
#[command(
    version,
    about = "Export accessible Matrix room history to a local archive"
)]
struct Args {
    #[arg(long)]
    user: OwnedUserId,
    #[arg(long)]
    output: PathBuf,
    #[arg(long)]
    homeserver: Option<url::Url>,
    #[arg(long)]
    include_media: bool,
    #[arg(long)]
    non_interactive: bool,
    #[arg(
        long,
        help = "Rescan the full accessible history instead of updating the existing archive"
    )]
    full: bool,
}

fn main() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(args) => args,
        Err(error) => {
            let failed = error.use_stderr();
            let _ = error.print();
            return if failed {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            };
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("matrix-export: could not start the runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    let interrupted = Arc::new(AtomicBool::new(false));
    if let Err(error) =
        signal_hook::flag::register(signal_hook::consts::SIGINT, interrupted.clone())
    {
        eprintln!("matrix-export: could not listen for Ctrl+C: {error}");
        return ExitCode::FAILURE;
    }
    let exit = runtime.block_on(run_until_interrupt(&args, &interrupted));
    runtime.shutdown_timeout(Duration::from_millis(200));
    exit
}

async fn run_until_interrupt(args: &Args, interrupted: &AtomicBool) -> ExitCode {
    let wait = async {
        let mut interval = tokio::time::interval(Duration::from_millis(50));
        while !interrupted.load(Ordering::Relaxed) {
            interval.tick().await;
        }
    };
    tokio::select! {
        biased;
        () = wait => {
            eprintln!("Export interrupted. Rerun the same command to resume.");
            ExitCode::from(130)
        },
        result = export::run(args) => match result {
            Ok(partial) => ExitCode::from(if partial { 2 } else { 0 }),
            Err(error) => {
                eprintln!("matrix-export: {error:#}");
                ExitCode::FAILURE
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_required_arguments_and_rejects_invalid_ids() {
        let args = Args::try_parse_from([
            "matrix-export",
            "--user",
            "@alice:example.test",
            "--output",
            "archive",
        ])
        .unwrap();
        assert!(!args.include_media);
        assert!(
            Args::try_parse_from(["matrix-export", "--user", "alice", "--output", "archive"])
                .is_err()
        );
        assert_eq!(
            Args::try_parse_from(["matrix-export", "--help"])
                .err()
                .unwrap()
                .kind(),
            clap::error::ErrorKind::DisplayHelp
        );
    }
}

#[cfg(test)]
mod verification;
