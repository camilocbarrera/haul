//! `haul`: the command line. Every command has a JSON shape, prints it when
//! stdout is not a terminal or `--json` is passed, and exits with the code the
//! error contract defines.

mod commands;
mod output;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand, ValueEnum};
use output::Output;

#[derive(Parser)]
#[command(name = "haul", version, about = "Fast, agent-operated data movement", long_about = None)]
struct Cli {
    /// Path to the pipeline config.
    #[arg(long, global = true, default_value = "haul.yaml", env = "HAUL_CONFIG")]
    config: PathBuf,

    /// Print JSON. Implied when stdout is not a terminal.
    #[arg(long, global = true)]
    json: bool,

    /// File with NAME=value lines for `${env:NAME}` and `${secret:NAME}`.
    /// Defaults to `.env` next to the config, when it exists. Variables already
    /// set in the shell win.
    #[arg(long, global = true, env = "HAUL_ENV_FILE")]
    env_file: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create haul.yaml and the .haul state directory in the current folder.
    Init {
        /// Also add a connector haul ships, by name. Repeatable.
        #[arg(long = "connector")]
        connectors: Vec<String>,
        /// Overwrite an existing haul.yaml.
        #[arg(long)]
        force: bool,
    },
    /// Check every configured source and destination.
    Doctor,
    /// Read a source's catalog: tables, columns, keys, cursor candidates.
    Discover {
        /// Source name from haul.yaml.
        source: String,
        /// Only tables matching this pattern, for example `public.*`.
        #[arg(long)]
        pattern: Option<String>,
    },
    /// Show what a run would do without moving data.
    Plan {
        /// Pipeline name from haul.yaml.
        pipeline: String,
    },
    /// Move data for a pipeline, a schedule, or everything.
    Run {
        /// Pipeline name from haul.yaml.
        #[arg(required_unless_present_any = ["schedule", "all"])]
        pipeline: Option<String>,
        /// Every pipeline on this schedule, in order, then the models they
        /// make stale. `haul schedule list` names them.
        #[arg(long, conflicts_with_all = ["pipeline", "all"])]
        schedule: Option<String>,
        /// Every pipeline in haul.yaml, scheduled or not, then the models.
        #[arg(long, conflicts_with_all = ["pipeline", "schedule"])]
        all: bool,
        /// Preview: stop each stream after roughly this many rows. Cursors are
        /// not advanced and nothing is soft-deleted.
        #[arg(long)]
        limit: Option<usize>,
        /// Plan and connect, move nothing.
        #[arg(long)]
        dry_run: bool,
        /// Only these streams, by source name. Repeatable. One pipeline only.
        #[arg(long = "stream", conflicts_with_all = ["schedule", "all"])]
        streams: Vec<String>,
    },
    /// The cadences haul.yaml declares, and what each one runs.
    Schedule {
        #[command(subcommand)]
        command: ScheduleCommand,
    },
    /// Inspect or reset saved cursors.
    State {
        #[command(subcommand)]
        command: StateCommand,
    },
    /// Author and test declarative REST connectors.
    Connector {
        #[command(subcommand)]
        command: ConnectorCommand,
    },
    /// SQL models built from synced data.
    Models {
        #[command(subcommand)]
        command: ModelsCommand,
    },
    /// What the warehouse holds and means, for agents and people building on
    /// it: search, describe tables, and check queries before they ship.
    Context {
        #[command(subcommand)]
        command: ContextCommand,
    },
    /// Serve the context commands to an agent as MCP tools, over stdio.
    Mcp {
        #[command(flatten)]
        target: ContextTarget,
    },
}

/// Which warehouse a context command reads.
#[derive(Args)]
pub struct ContextTarget {
    /// Destination in haul.yaml to read. Defaults to the one models run in,
    /// or the only one.
    #[arg(long)]
    pub destination: Option<String>,
    /// Read a warehouse without haul.yaml: `md:<database>`, with the token
    /// from MOTHERDUCK_TOKEN, or a DuckDB file path. Opens read-only.
    #[arg(long, conflicts_with = "destination")]
    pub warehouse: Option<String>,
}

#[derive(Subcommand)]
enum ContextCommand {
    /// Find the tables and columns that answer a question, models first.
    Search {
        /// The question or keywords, for example `mcp calls per organization`.
        #[arg(required = true, num_args = 1..)]
        query: Vec<String>,
        /// How many tables to return.
        #[arg(long, default_value_t = 8)]
        limit: usize,
        #[command(flatten)]
        target: ContextTarget,
    },
    /// Everything known about one table or model: meaning, columns, origin,
    /// freshness and lineage.
    Describe {
        /// `schema.table`, or a name only one table has.
        table: String,
        #[command(flatten)]
        target: ContextTarget,
    },
    /// Review one SELECT before it ships: whether it plans, reads models
    /// rather than raw tables, filters deleted rows, and uses personal data.
    /// Exits 1 when the query has errors.
    Check {
        /// A .sql file, or `-` for stdin. `{{ ref() }}` and `{{ source() }}`
        /// resolve through haul.yaml.
        file: String,
        #[command(flatten)]
        target: ContextTarget,
    },
}

#[derive(Subcommand)]
enum ModelsCommand {
    /// List models in dependency order.
    List,
    /// Materialize models in the warehouse.
    Run {
        /// Only these models. Repeatable.
        #[arg(long = "select")]
        select: Vec<String>,
    },
}

#[derive(Subcommand)]
enum ScheduleCommand {
    /// Every schedule: its cron, when it next fires, and what it runs.
    List,
}

#[derive(Subcommand)]
enum StateCommand {
    /// Print the saved state of a pipeline.
    Get { pipeline: String },
    /// Forget saved cursors so the next run starts over.
    Reset {
        /// Pipeline name from haul.yaml.
        pipeline: String,
        /// Only this stream, for example `public.requests`.
        #[arg(long)]
        stream: Option<String>,
        /// Required: resetting forces a full re-read on the next run.
        #[arg(long)]
        confirm: bool,
    },
}

#[derive(Subcommand)]
enum ConnectorCommand {
    /// Check a manifest offline: structure, templates, keys, secrets. No network.
    Validate {
        /// Path to the manifest YAML.
        manifest: PathBuf,
    },
    /// The connectors haul ships, ready to use by name.
    List,
    /// Write a connector haul ships into the project, to change it.
    Eject {
        /// The connector name, from `haul connector list`.
        connector: String,
        /// Directory for the manifest. Defaults to `connectors/`.
        #[arg(long)]
        into: Option<PathBuf>,
    },
    /// Print the JSON Schema every manifest follows.
    Schema,
    /// Describe a connector's tables and columns from the API's OpenAPI spec,
    /// into <manifest>.docs.yaml next to the manifest. Hand edits are kept.
    Docs {
        /// Path to the manifest YAML.
        manifest: PathBuf,
        /// The OpenAPI 3 spec: a file path or an https URL, JSON or YAML.
        #[arg(long)]
        openapi: String,
        /// Replace entries edited by hand instead of keeping them.
        #[arg(long)]
        overwrite: bool,
    },
    /// Run a connector end to end into a scratch DuckDB and report readiness.
    Test(TestArgs),
}

#[derive(Args)]
pub struct TestArgs {
    /// Path to the manifest YAML.
    pub manifest: PathBuf,
    /// Where HTTP goes: `live` calls the API, `record` calls it and writes a
    /// cassette, `replay` answers from the cassette without network or secrets.
    #[arg(long, value_enum, default_value_t = HttpModeArg::Live)]
    pub http: HttpModeArg,
    /// Cassette path. Defaults to the manifest's `tests.cassette`.
    #[arg(long)]
    pub cassette: Option<PathBuf>,
    /// Rows per stream. Defaults to the manifest's `tests.limit`.
    #[arg(long)]
    pub limit: Option<usize>,
    /// Only these streams. Repeatable.
    #[arg(long = "stream")]
    pub streams: Vec<String>,
    /// Accept the current table shapes as the new schema snapshot.
    #[arg(long)]
    pub update_snapshot: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HttpModeArg {
    Live,
    Record,
    Replay,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    init_tracing();
    let output = Output::new(cli.json);

    if let Err(error) = load_env_file(&cli.config, cli.env_file.as_deref()) {
        output.error(&error);
        return ExitCode::from(error.exit_code() as u8);
    }

    let result = match cli.command {
        Command::Init { connectors, force } => commands::pipeline::init(&output, &cli.config, force, &connectors),
        Command::Doctor => commands::pipeline::doctor(&output, &cli.config).await,
        Command::Discover { source, pattern } => {
            commands::pipeline::discover(&output, &cli.config, &source, pattern.as_deref()).await
        }
        Command::Plan { pipeline } => commands::pipeline::plan(&output, &cli.config, &pipeline).await,
        Command::Run {
            pipeline,
            schedule,
            all: _,
            limit,
            dry_run,
            streams,
        } => match pipeline {
            Some(pipeline) => commands::pipeline::run(&output, &cli.config, &pipeline, limit, dry_run, streams).await,
            None => commands::pipeline::run_group(&output, &cli.config, schedule.as_deref(), limit, dry_run).await,
        },
        Command::Schedule { command } => match command {
            ScheduleCommand::List => commands::schedule::list(&output, &cli.config),
        },
        Command::State { command } => match command {
            StateCommand::Get { pipeline } => commands::pipeline::state_get(&output, &cli.config, &pipeline),
            StateCommand::Reset {
                pipeline,
                stream,
                confirm,
            } => commands::pipeline::state_reset(&output, &cli.config, &pipeline, stream.as_deref(), confirm),
        },
        Command::Models { command } => match command {
            ModelsCommand::List => commands::models::list(&output, &cli.config),
            ModelsCommand::Run { select } => commands::models::run(&output, &cli.config, &select),
        },
        Command::Context { command } => match command {
            ContextCommand::Search { query, limit, target } => {
                commands::context::search(&output, &cli.config, &target, &query, limit)
            }
            ContextCommand::Describe { table, target } => {
                commands::context::describe(&output, &cli.config, &target, &table)
            }
            ContextCommand::Check { file, target } => commands::context::check(&output, &cli.config, &target, &file),
        },
        Command::Mcp { target } => commands::mcp::serve(&cli.config, &target),
        Command::Connector { command } => match command {
            ConnectorCommand::Validate { manifest } => commands::connector::validate(&output, &manifest),
            ConnectorCommand::List => commands::connector::list(&output),
            ConnectorCommand::Eject { connector, into } => {
                commands::connector::eject(&output, &cli.config, &connector, into.as_deref())
            }
            ConnectorCommand::Schema => commands::connector::schema(&output),
            ConnectorCommand::Docs {
                manifest,
                openapi,
                overwrite,
            } => commands::connector::docs(&output, &manifest, &openapi, overwrite).await,
            ConnectorCommand::Test(args) => commands::connector::test(&output, &args).await,
        },
    };

    match result {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            output.error(&error);
            ExitCode::from(error.exit_code() as u8)
        }
    }
}

/// Installs the `.env` file before any command resolves a placeholder. An
/// explicit `--env-file` must exist; the default one is optional.
fn load_env_file(config: &Path, explicit: Option<&Path>) -> haul_core::Result<()> {
    let path = match explicit {
        Some(path) => path.to_path_buf(),
        None => {
            let default = commands::config_dir(config).join(".env");
            if !default.exists() {
                return Ok(());
            }
            default
        }
    };
    haul_core::env::install(haul_core::env::DotEnv::load(&path)?);
    Ok(())
}

fn init_tracing() {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_env("HAUL_LOG").unwrap_or_else(|_| EnvFilter::new("warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_target(false)
        .init();
}
