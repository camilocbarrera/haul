//! `haul`: the command line. Every command has a JSON shape, prints it when
//! stdout is not a terminal or `--json` is passed, and exits with the code the
//! error contract defines (`docs/cli-contract.md`).

mod commands;
mod output;
mod signals;

use std::io::IsTerminal;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{ArgAction, Args, CommandFactory, Parser, Subcommand, ValueEnum};
use haul_core::error::{HaulError, exit};
use output::Output;

/// What `haul --version` prints: the release, the commit and the target.
const LONG_VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (",
    env!("HAUL_BUILD_COMMIT"),
    " ",
    env!("HAUL_BUILD_TARGET"),
    ")"
);

const AFTER_HELP: &str = "\
Output is JSON when stdout is not a terminal, or with --json. Logs go to stderr.
Exit codes: 0 ok, 1 error, 2 auth or missing secret, 3 validation or usage,
4 confirmation required, 130 interrupted. See docs/cli-contract.md.";

#[derive(Parser)]
#[command(
    name = "haul",
    version,
    long_version = LONG_VERSION,
    about = "Fast, agent-operated data movement",
    long_about = None,
    after_help = AFTER_HELP
)]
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

    /// More detail on stderr: -v info, -vv debug, -vvv trace. `HAUL_LOG`
    /// overrides it.
    #[arg(short, long, global = true, action = ArgAction::Count)]
    verbose: u8,

    /// Only errors on stderr. `HAUL_LOG` overrides it.
    #[arg(short, long, global = true, conflicts_with = "verbose")]
    quiet: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create haul.yaml and the .haul state directory in the current folder.
    #[command(
        after_long_help = "Examples:\n  haul init --connector clerk     # a database, Clerk and a local warehouse\n  cp .env.example .env            # then fill in the credentials\n  haul doctor"
    )]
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
    /// Show what a sync would do without moving data.
    Plan {
        /// Pipeline name from haul.yaml.
        pipeline: String,
    },
    /// Move data for a pipeline, a schedule, or everything.
    #[command(
        after_long_help = "Examples:\n  haul sync app_to_local\n  haul sync app_to_local --limit 100 --stream public.requests   # a preview\n  haul sync --schedule hourly      # a cadence's pipelines, then their models\n  haul sync --all --dry-run"
    )]
    Sync {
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
    /// Materialize SQL models in the warehouse.
    #[command(
        after_long_help = "Examples:\n  haul build                     # every model\n  haul build -s org_overview     # one model\n  haul build -s +org_overview    # it and everything it reads\n  haul build -s org_identity+    # it and everything that reads it\n  haul build -s source:clerk+    # every model built from a source\n  haul build --exclude org_usage_daily\n  haul build --full-refresh -s org_usage_daily   # an incremental model, from nothing\n\nModels are .sql files with dbt's source(), ref(), config() and\nis_incremental(). See docs/models.md."
    )]
    Build {
        #[command(flatten)]
        selection: Selection,
        /// Fill incremental models from nothing instead of adding to them.
        #[arg(long, short = 'f')]
        full_refresh: bool,
    },
    /// Run data tests: the project's own, and the ones haul derives from the
    /// keys, values and references it knows. Exits 1 when any fails.
    #[command(
        after_long_help = "Examples:\n  haul test                                 # everything\n  haul test -s org_overview                 # the tests on one model\n  haul test -s source:clerk                 # the tests on what a source lands\n  haul test -s unique_org_overview_org_id   # one test\n  haul history --failed                     # what failed before\n\nTests are written as in dbt: `data_tests:` in a .yml file beside the models,\nand .sql files under tests/. See docs/tests.md."
    )]
    Test {
        #[command(flatten)]
        selection: Selection,
    },
    /// What a change does to the data before it ships: each model as its file
    /// has it, compared with the table in the warehouse. Or two tables, such as
    /// one another tool landed and the one haul did. Writes nothing.
    #[command(
        after_long_help = "Examples:\n  haul diff                                # every model against its table\n  haul diff -s org_overview                # one model\n  haul diff -s org_overview+               # and what it changes downstream\n  haul diff -s org_overview --key org_id   # match rows by a column\n  haul diff fivetran.orders app.orders     # two tables\n\nRows are matched by the model's unique_key, by a column with a `unique` data\ntest, or by a table's primary key. See docs/diff.md."
    )]
    Diff {
        /// Compare two tables, `schema.table` or `database.schema.table`,
        /// instead of models.
        #[arg(num_args = 2, value_names = ["BEFORE", "AFTER"], conflicts_with_all = ["select", "exclude"])]
        tables: Vec<String>,
        #[command(flatten)]
        selection: Selection,
        /// Column that identifies a row. Repeatable, or separated by commas.
        #[arg(long, value_delimiter = ',')]
        key: Vec<String>,
        /// Column to leave out of the comparison. Repeatable, or separated by
        /// commas.
        #[arg(long, value_delimiter = ',')]
        ignore: Vec<String>,
        #[command(flatten)]
        target: ContextTarget,
    },
    /// Who is told when something breaks. Alerts are set up in haul.yaml.
    Alerts {
        #[command(subcommand)]
        command: AlertsCommand,
    },
    /// What each pipeline last synced, which models a sync left stale, and
    /// which streams failed.
    #[command(
        after_long_help = "Examples:\n  haul status\n  haul status --warehouse md:analytics   # from any repo, read-only"
    )]
    Status {
        #[command(flatten)]
        target: ContextTarget,
    },
    /// What past runs did, newest first: rows, time and errors for each table
    /// synced and model built, and the data tests that did not pass.
    #[command(
        after_long_help = "Examples:\n  haul history\n  haul history --failed                      # what went wrong, and when\n  haul history --pipeline app_to_local --limit 100\n  haul history --kind test                   # data tests, passed ones too\n\nThe same rows are a plain table, _haul.runs, for any SQL tool."
    )]
    History {
        /// Only this pipeline's runs.
        #[arg(long)]
        pipeline: Option<String>,
        /// Only what failed, was skipped, or warned.
        #[arg(long)]
        failed: bool,
        /// Only syncs, models, data tests, or checks for deleted rows that failed.
        #[arg(long)]
        kind: Option<RunKind>,
        /// How many rows to return.
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[command(flatten)]
        target: ContextTarget,
    },
    /// Find the tables and columns that answer a question, models first.
    #[command(
        after_long_help = "Examples:\n  haul search mcp calls per organization\n  haul search churn --warehouse md:analytics --limit 3"
    )]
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
    /// The sources, tables and models of the warehouse as one graph, with what
    /// is failing or stale. JSON for an agent; `--out` writes it for a person.
    #[command(
        after_long_help = "Examples:\n  haul lineage --json                          # the whole graph: nodes, edges, states\n  haul lineage analytics.revenue_daily         # one table, what feeds it and what reads it\n  haul lineage --out lineage.html              # a page to open, one file, no network\n  haul lineage revenue_daily --out lineage.md  # a flowchart a pull request draws\n  gh pr comment --body-file lineage.md         # post it"
    )]
    Lineage {
        /// Narrow the graph to this table, everything that feeds it and
        /// everything that reads it: `schema.table`, a name only one table
        /// has, or `source:<name>`.
        table: Option<String>,
        /// Write a file instead of printing the graph. The extension picks
        /// the format: `.html` a page to open, `.md` a Mermaid flowchart with
        /// what needs attention, `.mmd` the flowchart alone, `.json` the graph.
        #[arg(long, value_name = "FILE")]
        out: Option<PathBuf>,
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
    /// The SQL models a project defines: list them, or print their SQL.
    Models {
        #[command(subcommand)]
        command: ModelsCommand,
    },
    /// Serve search, describe and check to an agent as MCP tools, over stdio.
    Mcp {
        #[command(flatten)]
        target: ContextTarget,
    },
    /// The verbs `run` and `context` became their own commands.
    #[command(hide = true)]
    Run {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// The verbs `run` and `context` became their own commands.
    #[command(hide = true)]
    Context {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Print a shell completion script, for example
    /// `haul completions zsh > ~/.zfunc/_haul`.
    Completions {
        /// The shell to complete for.
        shell: clap_complete::Shell,
    },
    /// Write man pages for haul and every subcommand into a directory.
    #[command(hide = true)]
    Man {
        /// Where `haul.1` and the subcommand pages go.
        dir: PathBuf,
    },
}

/// Which warehouse a command that reads context opens.
#[derive(Args)]
pub(crate) struct ContextTarget {
    /// Destination in haul.yaml to read. Defaults to the one models run in,
    /// or the only one.
    #[arg(long)]
    pub(crate) destination: Option<String>,
    /// Read a warehouse without haul.yaml: `md:<database>`, with the token
    /// from MOTHERDUCK_TOKEN, or a DuckDB file path. Opens read-only.
    #[arg(long, conflicts_with = "destination")]
    pub(crate) warehouse: Option<String>,
}

#[derive(Subcommand)]
enum ModelsCommand {
    /// List models in dependency order.
    List {
        #[command(flatten)]
        selection: Selection,
    },
    /// Materializing models is `haul build`.
    #[command(hide = true)]
    Run {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Print the SQL a model runs, with every ref() and source() resolved.
    Compile {
        #[command(flatten)]
        selection: Selection,
    },
}

/// Which models a command acts on, in dbt's selector syntax.
#[derive(Args)]
pub(crate) struct Selection {
    /// Models to act on: `name`, `+name` for what it reads, `name+` for what
    /// reads it, or `source:<name>[.<table>]` for the models built from a
    /// source. Repeatable. Every model by default.
    #[arg(long = "select", short = 's')]
    pub(crate) select: Vec<String>,
    /// Models to leave out, in the same syntax. Repeatable.
    #[arg(long = "exclude")]
    pub(crate) exclude: Vec<String>,
}

#[derive(Subcommand)]
enum ScheduleCommand {
    /// Every schedule: its cron, when it next fires, and what it runs.
    List,
}

#[derive(Subcommand)]
enum StateCommand {
    /// Print the saved state of a pipeline.
    Get {
        /// Pipeline name from haul.yaml.
        pipeline: String,
    },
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
    /// into `<manifest>.docs.yaml` next to the manifest. Hand edits are kept.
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
    #[command(
        after_long_help = "Examples:\n  haul connector test connectors/acme.yaml --http replay        # offline, no secrets\n  haul connector test connectors/acme.yaml --http record --limit 50"
    )]
    Test(TestArgs),
}

#[derive(Args)]
pub(crate) struct TestArgs {
    /// Path to the manifest YAML.
    pub(crate) manifest: PathBuf,
    /// Where HTTP goes: `live` calls the API, `record` calls it and writes a
    /// cassette, `replay` answers from the cassette without network or secrets.
    #[arg(long, value_enum, default_value_t = HttpModeArg::Live)]
    pub(crate) http: HttpModeArg,
    /// Cassette path. Defaults to the manifest's `tests.cassette`.
    #[arg(long)]
    pub(crate) cassette: Option<PathBuf>,
    /// Rows per stream. Defaults to the manifest's `tests.limit`.
    #[arg(long)]
    pub(crate) limit: Option<usize>,
    /// Only these streams. Repeatable.
    #[arg(long = "stream")]
    pub(crate) streams: Vec<String>,
    /// Accept the current table shapes as the new schema snapshot.
    #[arg(long)]
    pub(crate) update_snapshot: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum HttpModeArg {
    Live,
    Record,
    Replay,
}

#[derive(Subcommand)]
enum AlertsCommand {
    /// Send one message to the webhook in haul.yaml, to see it arrive.
    Test,
}

/// What a row of `haul history` is about.
#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum RunKind {
    Sync,
    Model,
    Test,
    Deletes,
}

impl RunKind {
    /// The `kind` its rows have in `_haul.runs`.
    fn name(self) -> &'static str {
        match self {
            RunKind::Sync => "sync",
            RunKind::Model => "model",
            RunKind::Test => "test",
            RunKind::Deletes => "deletes",
        }
    }
}

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => return usage_error(&error),
    };
    init_tracing(cli.verbose, cli.quiet);
    // Writing to the process environment is only sound while no other thread
    // reads it, so it happens here, before the runtime starts any.
    haul_dest_duckdb::pin_motherduck_host();

    // `haul mcp` owns stdout for protocol messages; its errors go to stderr.
    let output = match cli.command {
        Command::Mcp { .. } => Output::stderr_only(),
        _ => Output::new(cli.json),
    };
    if let Err(error) = load_env_file(&cli.config, cli.env_file.as_deref()) {
        output.error(&error);
        return ExitCode::from(error.exit_code());
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(e) => {
            let error = HaulError::internal(format!("cannot start the async runtime: {e}")).with_source(e);
            output.error(&error);
            return ExitCode::from(error.exit_code());
        }
    };

    // A panic is a bug, but the caller still gets the error contract: one
    // JSON document and exit 1, not Rust's 101.
    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(async {
            signals::watch(output);
            dispatch(cli, output).await
        })
    }));
    let code = match outcome {
        Ok(Ok(code)) => code,
        Ok(Err(error)) => {
            output.error(&error);
            error.exit_code()
        }
        Err(panic) => {
            let error = HaulError::internal(format!("haul crashed: {}", panic_message(panic.as_ref())))
                .with_fix("This is a bug in haul. Run the command again with RUST_BACKTRACE=1 and report the output.");
            output.error(&error);
            error.exit_code()
        }
    };
    ExitCode::from(code)
}

/// A command whose name changed. Naming them as values rather than strings
/// keeps the error honest when the new names are edited.
enum Renamed {
    /// `haul run` split into `haul sync` and `haul build`.
    Run,
    /// `haul models run` became `haul build`.
    ModelsRun,
    /// `haul context <verb>` became `haul <verb>`.
    Context,
}

/// The error a renamed command answers with: what it is called now, rebuilt
/// from what was typed, so a script or an agent's instructions are one edit
/// away.
fn moved(old: Renamed, args: &[String]) -> HaulError {
    let with_args = |verb: &str, rest: &[String]| {
        let mut command = verb.to_string();
        for arg in rest {
            command.push(' ');
            command.push_str(arg);
        }
        command
    };
    let context_verbs = "The context commands are verbs of their own: haul search, haul describe, haul check.";
    let (was, fix, now) = match (&old, args.split_first()) {
        (Renamed::Context, Some((verb, rest))) if matches!(verb.as_str(), "search" | "describe" | "check") => (
            "haul context",
            context_verbs,
            Some(with_args(&format!("haul {verb}"), rest)),
        ),
        (Renamed::Context, _) => ("haul context", context_verbs, None),
        (Renamed::ModelsRun, _) => (
            "haul models run",
            "Materializing models is `haul build`, which takes the same selectors.",
            Some(with_args("haul build", args)),
        ),
        (Renamed::Run, _) => (
            "haul run",
            "`haul sync <pipeline>` moves data; `haul build` materializes SQL models.",
            Some(with_args("haul sync", args)),
        ),
    };
    let error = HaulError::validation(format!("{was} moved")).with_fix(fix);
    match now {
        Some(now) => error.with_next_action(now),
        None => error,
    }
}

/// Runs the command. Every command returns the process exit code.
async fn dispatch(cli: Cli, output: Output) -> haul_core::Result<u8> {
    match cli.command {
        Command::Init { connectors, force } => commands::pipeline::init(&output, &cli.config, force, &connectors),
        Command::Doctor => commands::pipeline::doctor(&output, &cli.config).await,
        Command::Discover { source, pattern } => {
            commands::pipeline::discover(&output, &cli.config, &source, pattern.as_deref()).await
        }
        Command::Plan { pipeline } => commands::pipeline::plan(&output, &cli.config, &pipeline).await,
        Command::Sync {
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
        Command::Build {
            selection,
            full_refresh,
        } => commands::models::build(&output, &cli.config, &selection, full_refresh).await,
        Command::Test { selection } => commands::tests::test(&output, &cli.config, &selection).await,
        Command::Diff {
            tables,
            selection,
            key,
            ignore,
            target,
        } => {
            let options = haul_engine::diff::DiffOptions { key, ignore };
            commands::diff::diff(&output, &cli.config, &target, &tables, &selection, &options)
        }
        Command::Alerts { command } => match command {
            AlertsCommand::Test => commands::alerts::test(&output, &cli.config).await,
        },
        Command::Status { target } => commands::context::status(&output, &cli.config, &target),
        Command::History {
            pipeline,
            failed,
            kind,
            limit,
            target,
        } => {
            let filter = haul_core::history::RunFilter {
                pipeline,
                failed,
                kind: kind.map(|k| k.name().to_string()),
                standing: false,
                limit,
            };
            commands::context::history(&output, &cli.config, &target, &filter)
        }
        Command::Search { query, limit, target } => {
            commands::context::search(&output, &cli.config, &target, &query, limit)
        }
        Command::Describe { table, target } => commands::context::describe(&output, &cli.config, &target, &table),
        Command::Lineage { table, out, target } => {
            commands::lineage::lineage(&output, &cli.config, &target, table.as_deref(), out.as_deref())
        }
        Command::Check { file, target } => commands::context::check(&output, &cli.config, &target, &file),
        Command::Models { command } => match command {
            ModelsCommand::List { selection } => commands::models::list(&output, &cli.config, &selection),
            ModelsCommand::Compile { selection } => commands::models::compile(&output, &cli.config, &selection),
            ModelsCommand::Run { args } => Err(moved(Renamed::ModelsRun, &args)),
        },
        Command::Run { args } => Err(moved(Renamed::Run, &args)),
        Command::Context { args } => Err(moved(Renamed::Context, &args)),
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
        Command::Completions { shell } => {
            clap_complete::generate(shell, &mut Cli::command(), "haul", &mut std::io::stdout());
            Ok(exit::OK)
        }
        Command::Man { dir } => {
            std::fs::create_dir_all(&dir)
                .and_then(|()| clap_mangen::generate_to(Cli::command(), &dir))
                .map_err(|e| {
                    HaulError::internal(format!("cannot write man pages into {}: {e}", dir.display())).with_source(e)
                })?;
            Ok(exit::OK)
        }
    }
}

/// A command line clap could not parse. `--help` and `--version` print and
/// succeed; anything else is a usage error, which the contract files under
/// validation (exit 3), as JSON when the caller reads JSON.
fn usage_error(error: &clap::Error) -> ExitCode {
    use clap::error::ErrorKind;

    if matches!(error.kind(), ErrorKind::DisplayHelp | ErrorKind::DisplayVersion) {
        let _ = error.print();
        return ExitCode::SUCCESS;
    }
    let json = std::env::args_os().any(|arg| arg == "--json") || !std::io::stdout().is_terminal();
    if !json {
        let _ = error.print();
        return ExitCode::from(exit::VALIDATION);
    }
    let rendered = error.render().to_string();
    let message = if error.kind() == ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand {
        "a command is missing".to_string()
    } else {
        let first = rendered.lines().next().unwrap_or_default();
        first.strip_prefix("error: ").unwrap_or(first).to_string()
    };
    let fix = match rendered.lines().find_map(|line| line.trim().strip_prefix("Usage: ")) {
        Some(usage) => format!("Usage: {usage}. Add --help for every option."),
        None => "Run `haul --help` for the commands and flags.".to_string(),
    };
    Output::new(true).error(&HaulError::validation(message).with_fix(fix));
    ExitCode::from(exit::VALIDATION)
}

/// The text a panic carried, when it carried text.
fn panic_message(panic: &(dyn std::any::Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message")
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

/// The crates `-v` makes louder. Everything else stays at `warn`, so
/// `-vvv` shows haul's own trace without every HTTP frame.
const HAUL_TARGETS: [&str; 6] = [
    "haul",
    "haul_core",
    "haul_engine",
    "haul_source_postgres",
    "haul_source_rest",
    "haul_dest_duckdb",
];

/// Logs to stderr. `HAUL_LOG` (an `EnvFilter` directive) wins over the flags.
/// Colour only on a terminal, and never with `NO_COLOR` set.
fn init_tracing(verbose: u8, quiet: bool) {
    use tracing_subscriber::EnvFilter;

    let filter = EnvFilter::try_from_env("HAUL_LOG").unwrap_or_else(|_| {
        let level = match (quiet, verbose) {
            (true, _) => return EnvFilter::new("error"),
            (false, 0) => return EnvFilter::new("warn"),
            (false, 1) => "info",
            (false, 2) => "debug",
            (false, _) => "trace",
        };
        let haul = HAUL_TARGETS.map(|target| format!("{target}={level}")).join(",");
        EnvFilter::new(format!("warn,{haul}"))
    });
    let color = std::io::stderr().is_terminal() && std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty());
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(color)
        .with_target(false)
        .init();
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::Cli;

    #[test]
    fn the_command_line_definition_is_consistent() {
        Cli::command().debug_assert();
    }
}
