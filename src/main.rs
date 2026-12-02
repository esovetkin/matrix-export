mod archive;
mod attachment;
mod auth;
mod event;
mod export;
mod matrix;
mod mcp;
mod search;
mod search_cli;

use std::{
    fs, io,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use clap::Parser;
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId, OwnedUserId};
use serde::Deserialize;

const DEFAULT_CONFIG: &str = "matrix-export.toml";

#[derive(Parser)]
#[command(
    version,
    about = "Export accessible Matrix room history to a local archive"
)]
struct Cli {
    #[arg(
        long,
        global = true,
        help = "Read user and output from a TOML file (default: matrix-export.toml)"
    )]
    config: Option<PathBuf>,
    #[arg(
        long,
        global = true,
        help = "Matrix user ID, overriding the configured user"
    )]
    user: Option<OwnedUserId>,
    #[arg(
        long,
        global = true,
        help = "Archive directory, overriding the configured output"
    )]
    output: Option<PathBuf>,
    #[arg(long, global = true)]
    homeserver: Option<url::Url>,
    #[arg(long, global = true)]
    non_interactive: bool,
    #[arg(
        long,
        global = true,
        conflicts_with = "non_interactive",
        help = "Prompt to unlock the Matrix key backup or import room keys"
    )]
    recover_keys: bool,
    #[arg(
        long,
        global = true,
        help = "Rescan the full accessible history instead of updating the existing archive"
    )]
    full: bool,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Sync Matrix history and update the local search index
    Sync,
    /// Serve local Matrix archive search over MCP stdio
    Mcp,
    /// List messages and thread roots as JSON
    Search {
        #[arg(
            long,
            default_value = "",
            help = "Search message text with optional from:, date:, room:, and attachment: filters"
        )]
        query: String,
        #[arg(long, help = "Expand threads and sort by their latest message")]
        threads: bool,
        #[arg(long, help = "Stream batches as newline-delimited JSON arrays")]
        stream: bool,
    },
    /// Read a single archived message as JSON
    Message {
        #[arg(long)]
        room: OwnedRoomId,
        #[arg(long)]
        event: OwnedEventId,
    },
    /// Read the neighboring messages in the same room as JSON
    Context {
        #[arg(long)]
        room: OwnedRoomId,
        #[arg(long)]
        event: OwnedEventId,
        #[arg(long)]
        older_from: Option<OwnedEventId>,
        #[arg(long)]
        newer_from: Option<OwnedEventId>,
    },
    /// Download one archived message's attachment outside the archive
    Attachment {
        #[arg(long)]
        room: OwnedRoomId,
        #[arg(long)]
        event: OwnedEventId,
        #[arg(
            long,
            help = "Download directory (default: system Downloads/matrix-export)"
        )]
        directory: Option<PathBuf>,
    },
    /// Maintain the local search index
    Index {
        #[command(subcommand)]
        action: IndexAction,
    },
    /// Maintain the local archive
    Archive {
        #[command(subcommand)]
        action: ArchiveAction,
    },
}

#[derive(clap::Subcommand)]
enum ArchiveAction {
    /// Report or reclaim unused archive and search index space
    Compact {
        #[arg(
            long,
            conflicts_with = "apply",
            help = "Report planned changes (default)"
        )]
        dry_run: bool,
        #[arg(long, help = "Apply the compaction to the local archive")]
        apply: bool,
    },
}

#[derive(clap::Subcommand)]
enum IndexAction {
    /// Rebuild the search index from the published archive
    Rebuild,
}

struct LocalArgs {
    user: Option<OwnedUserId>,
    output: PathBuf,
}

struct Args {
    user: OwnedUserId,
    output: PathBuf,
    homeserver: Option<url::Url>,
    non_interactive: bool,
    recover_keys: bool,
    full: bool,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    user: Option<OwnedUserId>,
    output: Option<PathBuf>,
}

impl Cli {
    fn resolve_local(&self, default_config: &Path) -> Result<LocalArgs> {
        let path = self.config.as_deref().unwrap_or(default_config);
        let config: Config = match fs::read_to_string(path) {
            Ok(text) => toml::from_str(&text)
                .with_context(|| format!("invalid config {}", path.display()))?,
            Err(error) if error.kind() == io::ErrorKind::NotFound && self.config.is_none() => {
                Config::default()
            }
            Err(error) => {
                return Err(error).with_context(|| format!("reading config {}", path.display()));
            }
        };

        let user = self.user.clone().or(config.user);
        let output = self
            .output
            .clone()
            .or_else(|| {
                config
                    .output
                    .map(|output| path.parent().unwrap_or(Path::new("")).join(output))
            })
            .context("specify --output or set output in the config file")?;

        Ok(LocalArgs { user, output })
    }

    fn resolve(self, default_config: &Path) -> Result<Args> {
        anyhow::ensure!(
            !(self.recover_keys && self.non_interactive),
            "--recover-keys conflicts with --non-interactive"
        );
        let local = self.resolve_local(default_config)?;
        Ok(Args {
            user: local
                .user
                .context("specify --user or set user in the config file")?,
            output: local.output,
            homeserver: self.homeserver,
            non_interactive: self.non_interactive,
            recover_keys: self.recover_keys,
            full: self.full,
        })
    }
}

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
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
    if !matches!(cli.command, None | Some(Command::Sync)) {
        return match run_local(&cli) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("matrix-export: {error:#}");
                ExitCode::FAILURE
            }
        };
    }
    let args = match cli.resolve(Path::new(DEFAULT_CONFIG)) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("matrix-export: {error:#}");
            return ExitCode::FAILURE;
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

fn run_local(cli: &Cli) -> Result<()> {
    anyhow::ensure!(
        (cli.homeserver.is_none() || matches!(cli.command, Some(Command::Attachment { .. })))
            && !cli.non_interactive
            && !cli.recover_keys
            && !cli.full,
        "sync options require the sync command"
    );
    let local = cli
        .resolve_local(Path::new(DEFAULT_CONFIG))
        .map_err(|error| {
            if matches!(cli.command, Some(Command::Mcp)) {
                anyhow::anyhow!(
                    "could not resolve the archive configuration; check --config and --output"
                )
            } else {
                error
            }
        })?;
    let account = local.user.as_deref().map(|user| user.as_str());
    match &cli.command {
        Some(Command::Mcp) => mcp::run(local.output, local.user),
        Some(Command::Search {
            query,
            threads,
            stream,
        }) => search_cli::search(&local.output, account, query, *threads, *stream),
        Some(Command::Message { room, event }) => {
            search_cli::message(&local.output, account, room, event)
        }
        Some(Command::Context {
            room,
            event,
            older_from,
            newer_from,
        }) => search_cli::context(
            &local.output,
            account,
            room,
            older_from.as_deref().unwrap_or(event),
            newer_from.as_deref().unwrap_or(event),
        ),
        Some(Command::Attachment {
            room,
            event,
            directory,
        }) => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            let path = runtime.block_on(attachment::run(
                local,
                cli.homeserver.clone(),
                room,
                event,
                directory.as_deref(),
            ))?;
            println!("{}", serde_json::to_string(&path)?);
            Ok(())
        }
        Some(Command::Archive {
            action: ArchiveAction::Compact { apply, .. },
        }) => archive::maintenance::compact(&local.output, account, *apply),
        Some(Command::Index {
            action: IndexAction::Rebuild,
        }) => {
            let stats = search::rebuild_local(&local.output, account)?;
            println!(
                "Indexed {} message records across {} rooms.",
                stats.messages, stats.rooms
            );
            Ok(())
        }
        _ => unreachable!(),
    }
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
        result = export::run(args, interrupted) => match result {
            _ if interrupted.load(Ordering::Relaxed) => {
                eprintln!("Export interrupted. Rerun the same command to resume.");
                ExitCode::from(130)
            }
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
    fn parses_cli_flags_and_rejects_invalid_ids() {
        let args = Cli::try_parse_from([
            "matrix-export",
            "--user",
            "@alice:example.test",
            "--output",
            "archive",
        ])
        .unwrap();
        assert!(!args.recover_keys);
        assert!(Cli::try_parse_from(["matrix-export", "sync", "--include-media"]).is_err());
        assert!(
            Cli::try_parse_from(["matrix-export", "--user", "alice", "--output", "archive"])
                .is_err()
        );
        assert_eq!(
            Cli::try_parse_from(["matrix-export", "--help"])
                .err()
                .unwrap()
                .kind(),
            clap::error::ErrorKind::DisplayHelp
        );
    }
    #[test]
    fn resolves_default_and_explicit_configs_with_cli_overrides() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(DEFAULT_CONFIG);
        fs::write(
            &config,
            "user = \"@alice:example.test\"\noutput = \"archive\"\n",
        )
        .unwrap();

        let args = Cli::try_parse_from(["matrix-export"])
            .unwrap()
            .resolve(&config)
            .unwrap();
        assert_eq!(args.user.as_str(), "@alice:example.test");
        assert_eq!(args.output, dir.path().join("archive"));

        let args = Cli::try_parse_from([
            "matrix-export",
            "--config",
            config.to_str().unwrap(),
            "--user",
            "@bob:example.test",
            "--output",
            "./override",
            "--non-interactive",
        ])
        .unwrap()
        .resolve(Path::new("unused.toml"))
        .unwrap();
        assert_eq!(args.user.as_str(), "@bob:example.test");
        assert_eq!(args.output, PathBuf::from("./override"));
        assert!(args.non_interactive);
    }

    #[test]
    fn key_recovery_requires_an_explicit_interactive_request() {
        let cli = Cli::try_parse_from(["matrix-export", "--recover-keys"]).unwrap();
        assert!(cli.recover_keys);
        let conflict =
            Cli::try_parse_from(["matrix-export", "--recover-keys", "--non-interactive"])
                .err()
                .unwrap();
        assert_eq!(conflict.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[test]
    fn missing_default_is_optional_but_explicit_config_must_be_valid() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(DEFAULT_CONFIG);
        let flags = [
            "matrix-export",
            "--user",
            "@alice:example.test",
            "--output",
            "archive",
        ];
        assert!(Cli::try_parse_from(flags).unwrap().resolve(&config).is_ok());
        assert!(
            Cli::try_parse_from(["matrix-export"])
                .unwrap()
                .resolve(&config)
                .is_err()
        );

        let explicit = ["matrix-export", "--config", config.to_str().unwrap()];
        let missing = Cli::try_parse_from(explicit)
            .unwrap()
            .resolve(&config)
            .err()
            .unwrap();
        assert!(missing.to_string().contains("reading config"));

        fs::write(&config, "user = \"invalid\"").unwrap();
        let invalid = Cli::try_parse_from(explicit)
            .unwrap()
            .resolve(&config)
            .err()
            .unwrap();
        assert!(invalid.to_string().contains("invalid config"));
    }
    #[test]
    fn subcommands_share_config_and_allow_flags_on_either_side() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(DEFAULT_CONFIG);
        fs::write(&config, "output = \"archive\"\n").unwrap();
        for flags in [
            vec!["--output", "local", "search"],
            vec!["search", "--output", "local"],
            vec!["index", "--output", "local", "rebuild"],
            vec!["index", "rebuild", "--output", "local"],
        ] {
            let cli = Cli::try_parse_from(std::iter::once("matrix-export").chain(flags)).unwrap();
            let local = cli.resolve_local(&config).unwrap();
            assert_eq!(local.output, PathBuf::from("local"));
            assert!(local.user.is_none());
        }
        let cli = Cli::try_parse_from([
            "matrix-export",
            "--user",
            "@alice:example.test",
            "sync",
            "--full",
        ])
        .unwrap();
        assert!(matches!(cli.command, Some(Command::Sync)));
        let sync = cli.resolve(&config).unwrap();
        assert!(sync.full);
        assert_eq!(sync.output, dir.path().join("archive"));
    }
}

#[cfg(test)]
mod verification;
