//! The CLI contract (docs/cli-contract.md), end to end: the real binary, in a
//! scratch directory, with nothing from the network. stdout is a pipe here, so
//! every command answers in JSON, as it does for an agent.

#![expect(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "a failed setup step should fail the test loudly"
)]

use std::path::{Path, PathBuf};

use assert_cmd::Command;
use assert_cmd::cargo::cargo_bin_cmd;
use predicates::str::contains;
use serde_json::Value;

/// `haul` in `dir`, with none of the caller's haul settings leaking in.
fn haul(dir: &Path) -> Command {
    let mut command = cargo_bin_cmd!("haul");
    command
        .current_dir(dir)
        .env_remove("HAUL_CONFIG")
        .env_remove("HAUL_ENV_FILE")
        .env_remove("HAUL_LOG")
        .env("NO_COLOR", "1");
    command
}

/// Runs a command, checks its exit code, and parses the one JSON document it
/// printed.
fn json(command: &mut Command, code: i32) -> Value {
    let output = command.assert().code(code).get_output().stdout.clone();
    let doc: Value = serde_json::from_slice(&output).unwrap_or_else(|e| {
        panic!(
            "stdout is not one JSON document ({e}): {}",
            String::from_utf8_lossy(&output)
        )
    });
    assert!(doc["ok"].is_boolean(), "every document carries `ok`: {doc}");
    // Parsers keep the last of two equal keys and say nothing, so a repeated
    // `ok` would answer for only part of the command.
    let Keys(keys) = serde_json::from_slice(&output).unwrap();
    let mut seen = std::collections::HashSet::new();
    for key in &keys {
        assert!(seen.insert(key), "`{key}` appears twice in the document: {doc}");
    }
    doc
}

/// The top-level keys of a JSON document as written, repeats included.
struct Keys(Vec<String>);

impl<'de> serde::Deserialize<'de> for Keys {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Keys;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Keys, A::Error> {
                let mut keys = Vec::new();
                while let Some((key, _)) = map.next_entry::<String, serde::de::IgnoredAny>()? {
                    keys.push(key);
                }
                Ok(Keys(keys))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn version_names_the_release_the_commit_and_the_target() {
    let dir = tempfile::tempdir().unwrap();
    haul(dir.path())
        .arg("--version")
        .assert()
        .success()
        .stdout(contains(concat!("haul ", env!("CARGO_PKG_VERSION"), " (")));
}

#[test]
fn help_states_the_exit_codes() {
    let dir = tempfile::tempdir().unwrap();
    haul(dir.path())
        .arg("--help")
        .assert()
        .success()
        .stdout(contains("Exit codes: 0 ok"));
}

#[test]
fn a_bad_flag_is_a_usage_error_with_the_usage_as_the_fix() {
    let dir = tempfile::tempdir().unwrap();
    let doc = json(haul(dir.path()).args(["sync", "--no-such-flag"]), 3);
    assert_eq!(doc["ok"], false);
    assert_eq!(doc["error"]["code"], "validation");
    assert!(doc["error"]["message"].as_str().unwrap().contains("--no-such-flag"));
    assert!(doc["error"]["fix"].as_str().unwrap().starts_with("Usage: haul sync"));
}

#[test]
fn no_command_is_a_usage_error() {
    let dir = tempfile::tempdir().unwrap();
    let doc = json(&mut haul(dir.path()), 3);
    assert_eq!(doc["error"]["code"], "validation");
}

#[test]
fn a_missing_config_says_how_to_create_one() {
    let dir = tempfile::tempdir().unwrap();
    let doc = json(haul(dir.path()).arg("doctor"), 3);
    assert_eq!(doc["error"]["code"], "config");
    assert!(doc["error"]["fix"].as_str().unwrap().contains("haul init"));
}

#[test]
fn init_writes_a_project_once() {
    let dir = tempfile::tempdir().unwrap();
    let doc = json(haul(dir.path()).args(["init", "--connector", "clerk"]), 0);
    assert_eq!(doc["ok"], true);
    assert!(
        doc["variables"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "CLERK_SECRET_KEY")
    );
    for file in ["haul.yaml", ".env.example", ".gitignore"] {
        assert!(dir.path().join(file).exists(), "{file}");
    }
    let example = std::fs::read_to_string(dir.path().join(".env.example")).unwrap();
    assert!(example.contains("CLERK_SECRET_KEY="), "names the secret, never a value");

    let again = json(haul(dir.path()).arg("init"), 3);
    assert_eq!(again["error"]["code"], "config", "an existing haul.yaml is kept");
}

#[cfg(unix)]
#[test]
fn a_file_error_names_the_file() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let locked = dir.path().join("locked");
    std::fs::create_dir(&locked).unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o555)).unwrap();
    let doc = json(haul(&locked).arg("init"), 3);
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(doc["error"]["code"], "config");
    assert!(doc["error"]["message"].as_str().unwrap().contains("haul.yaml"), "{doc}");
}

#[test]
fn a_destructive_command_asks_for_confirmation() {
    let dir = tempfile::tempdir().unwrap();
    haul(dir.path())
        .args(["init", "--connector", "clerk"])
        .assert()
        .success();
    let doc = json(haul(dir.path()).args(["state", "reset", "clerk_to_local"]), 4);
    assert_eq!(doc["ok"], false);
    assert_eq!(doc["confirm_command"], "haul state reset clerk_to_local --confirm");
}

#[test]
fn a_missing_secret_exits_2_for_any_source() {
    let dir = tempfile::tempdir().unwrap();
    haul(dir.path())
        .args(["init", "--connector", "clerk"])
        .assert()
        .success();
    for (pipeline, secret) in [
        ("app_to_local", "APP_DATABASE_URL"),
        ("clerk_to_local", "CLERK_SECRET_KEY"),
    ] {
        let doc = json(haul(dir.path()).env_remove(secret).args(["sync", pipeline]), 2);
        assert_eq!(doc["error"]["code"], "auth", "{pipeline}: {doc}");
        assert!(doc.to_string().contains(secret), "{pipeline} names {secret}: {doc}");
    }
}

#[test]
fn schedule_list_reads_the_project() {
    let dir = tempfile::tempdir().unwrap();
    haul(dir.path())
        .args(["init", "--connector", "clerk"])
        .assert()
        .success();
    let doc = json(haul(dir.path()).args(["schedule", "list"]), 0);
    assert!(
        doc["unscheduled"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p == "clerk_to_local")
    );
}

#[test]
fn builtin_connectors_are_listed_with_their_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let doc = json(haul(dir.path()).args(["connector", "list"]), 0);
    let clerk = doc["connectors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["connector"] == "clerk")
        .expect("clerk ships with haul");
    assert_eq!(clerk["secrets"][0], "CLERK_SECRET_KEY");
}

#[test]
fn shipped_manifests_validate() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["clerk", "autumn", "pokeapi"] {
        let manifest = repo_root().join(format!("connectors/{name}.yaml"));
        let doc = json(haul(dir.path()).arg("connector").arg("validate").arg(&manifest), 0);
        assert_eq!(doc["ok"], true, "{name}: {doc}");
    }
}

#[test]
fn every_connector_haul_ships_replays_offline_without_secrets() {
    let dir = tempfile::tempdir().unwrap();
    // A copy, because a test run writes its schema snapshot next to the
    // manifest.
    let connectors = dir.path().join("connectors");
    copy_dir(&repo_root().join("connectors"), &connectors);

    let mut replayed = Vec::new();
    for entry in std::fs::read_dir(&connectors).unwrap() {
        let manifest = entry.unwrap().path();
        let name = match manifest.file_stem().and_then(|s| s.to_str()) {
            Some(name) if manifest.extension().and_then(|e| e.to_str()) == Some("yaml") => name.to_string(),
            _ => continue,
        };
        if name.ends_with(".docs") || !connectors.join(format!("tests/cassettes/{name}.json")).exists() {
            continue;
        }
        let doc = json(
            haul(dir.path())
                .env_remove("CLERK_SECRET_KEY")
                .env_remove("AUTUMN_SECRET_KEY")
                .args([
                    "connector",
                    "test",
                    &format!("connectors/{name}.yaml"),
                    "--http",
                    "replay",
                ]),
            0,
        );
        assert_eq!(doc["ok"], true, "{name}: {doc}");
        assert!(
            doc["streams"].as_array().unwrap().iter().all(|s| s["status"] == "ok"),
            "{name}: {doc}"
        );
        replayed.push(name);
    }
    replayed.sort();
    assert_eq!(
        replayed,
        vec!["autumn", "clerk", "pokeapi"],
        "every shipped cassette replays"
    );
}

#[test]
fn completions_print_a_script_for_the_shell() {
    let dir = tempfile::tempdir().unwrap();
    haul(dir.path())
        .args(["completions", "zsh"])
        .assert()
        .success()
        .stdout(contains("#compdef haul"));
    haul(dir.path())
        .args(["completions", "bash"])
        .assert()
        .success()
        .stdout(contains("_haul()"));
}

/// A project with two models, one reading the other, and no warehouse: enough
/// for the commands that only read the project.
fn project_with_models(dir: &Path) {
    haul(dir).args(["init", "--connector", "clerk"]).assert().success();
    let config = dir.join("haul.yaml");
    let mut text = std::fs::read_to_string(&config).unwrap();
    text.push_str("\nmodels:\n  destination: local\n  path: models\n  schema: analytics\n");
    std::fs::write(&config, text).unwrap();
    let models = dir.join("models");
    std::fs::create_dir_all(&models).unwrap();
    std::fs::write(
        models.join("identity.sql"),
        "select * from {{ source('clerk', 'organizations') }}\n",
    )
    .unwrap();
    std::fs::write(
        models.join("overview.sql"),
        "-- materialized: view\nselect * from {{ ref('identity') }}\n",
    )
    .unwrap();
}

/// A project whose source is a folder of CSV files, with one model over them.
/// Nothing here reaches the network, so this is the whole path a first run
/// takes: discover, sync, build, read back.
fn project_with_files(dir: &Path) {
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::write(
        dir.join("data/trainers.csv"),
        "trainer,region,badges,joined_on\nana,kanto,8,2026-01-14\nben,johto,5,2026-02-03\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("haul.yaml"),
        "version: 1\n\
         sources:\n  files:\n    type: csv\n    path: ./data\n\
         destinations:\n  local:\n    type: duckdb\n    path: ./haul.duckdb\n\
         pipelines:\n  files_to_local:\n    source: files\n    destination: local\n\
         models:\n  destination: local\n  path: models\n  schema: analytics\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.join("models")).unwrap();
    std::fs::write(
        dir.join("models/badges_by_region.sql"),
        "select region, sum(badges) as badges\n\
         from {{ source('files', 'trainers') }}\n\
         where _haul_deleted is not true\n\
         group by region\n",
    )
    .unwrap();
}

#[test]
fn a_folder_of_csv_files_syncs_and_a_model_builds_on_it() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());

    let doctor = json(haul(dir.path()).arg("doctor"), 0);
    assert_eq!(doctor["checks"][0]["kind"], "source:csv");

    // The file states its columns; their types come from the values.
    let discovered = json(haul(dir.path()).args(["discover", "files"]), 0);
    let columns = discovered["tables"][0]["columns"].as_array().unwrap();
    let types: Vec<(&str, &str)> = columns
        .iter()
        .map(|c| (c["name"].as_str().unwrap(), c["canonical"]["type"].as_str().unwrap()))
        .collect();
    assert_eq!(
        types,
        vec![
            ("trainer", "string"),
            ("region", "string"),
            ("badges", "long"),
            ("joined_on", "local_date"),
        ]
    );

    let synced = json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    assert_eq!(synced["streams"][0]["rows_written"], 2);
    // A file has no key and no cursor, so every run re-reads it.
    assert_eq!(synced["streams"][0]["mode"], "full refresh");
    assert_eq!(synced["streams"][0]["write"], "replace");
    assert_eq!(synced["models"]["models"][0]["status"], "ok");

    let described = json(haul(dir.path()).args(["describe", "files.trainers"]), 0);
    let landed: Vec<(&str, &str)> = described["table"]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| !c["system"].as_bool().unwrap_or(false))
        .map(|c| (c["name"].as_str().unwrap(), c["data_type"].as_str().unwrap()))
        .collect();
    assert_eq!(
        landed,
        vec![
            ("trainer", "VARCHAR"),
            ("region", "VARCHAR"),
            ("badges", "BIGINT"),
            ("joined_on", "DATE"),
        ],
        "the warehouse keeps the types the file implied"
    );
    assert_eq!(described["table"]["read_by"][0], "analytics.badges_by_region");
}

/// A roster with an email and a birthday, described in a docs file, under a
/// pipeline that must decide about every column of personal data.
fn project_with_personal_data(dir: &Path, stream: &str) {
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::write(
        dir.join("data/trainers.csv"),
        "trainer,email,born_on,badges\nana,ana@example.com,1998-03-02,8\nben,ben@example.com,2001-11-20,5\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("files.docs.yaml"),
        "tables:\n  trainers:\n    description: One row per trainer.\n    columns:\n      \
         trainer: { description: Display name., pii: name }\n      \
         email: { description: Where we write to them., format: email }\n      \
         born_on: { pii: other }\n      \
         badges: { description: Gym badges won. }\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("haul.yaml"),
        format!(
            "version: 1\n\
             sources:\n  files:\n    type: csv\n    path: ./data\n    docs: files.docs.yaml\n\
             destinations:\n  local:\n    type: duckdb\n    path: ./haul.duckdb\n\
             pipelines:\n  files_to_local:\n    source: files\n    destination: local\n    \
             hash_salt: ${{secret:HAUL_HASH_SALT}}\n    pii: strict\n    streams:\n      trainers:\n{stream}"
        ),
    )
    .unwrap();
}

#[test]
fn a_stream_says_which_columns_land_and_which_land_hashed() {
    let dir = tempfile::tempdir().unwrap();
    project_with_personal_data(
        dir.path(),
        "        exclude: [born_on]\n        hash: [email]\n        allow_pii: [trainer]\n",
    );

    // The docs file reaches discovery, so every command sees it.
    let discovered = json(haul(dir.path()).args(["discover", "files"]), 0);
    assert_eq!(discovered["tables"][0]["description"], "One row per trainer.");

    // The plan says what stays behind before anything moves, and needs no secret.
    let plan = json(
        haul(dir.path())
            .env_remove("HAUL_HASH_SALT")
            .args(["plan", "files_to_local"]),
        0,
    );
    let stream = &plan["streams"][0];
    assert_eq!(stream["columns"], 3);
    assert_eq!(stream["excluded"], serde_json::json!(["born_on"]));
    assert_eq!(stream["hashed"], serde_json::json!(["email"]));
    assert_eq!(stream["personal_data"], serde_json::json!(["trainer"]));

    // Hashing needs the salt, and a missing secret is exit 2 like any other.
    let unsalted = json(
        haul(dir.path())
            .env_remove("HAUL_HASH_SALT")
            .args(["sync", "files_to_local"]),
        2,
    );
    assert!(unsalted.to_string().contains("HAUL_HASH_SALT"), "{unsalted}");

    let synced = json(
        haul(dir.path())
            .env("HAUL_HASH_SALT", "a-long-random-value")
            .args(["sync", "files_to_local"]),
        0,
    );
    assert_eq!(synced["streams"][0]["rows_written"], 2);

    let described = json(haul(dir.path()).args(["describe", "files.trainers"]), 0);
    assert_eq!(described["table"]["description"], "One row per trainer.");
    let columns: Vec<&Value> = described["table"]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| !c["system"].as_bool().unwrap_or(false))
        .collect();
    let landed: Vec<(&str, &str)> = columns
        .iter()
        .map(|c| (c["name"].as_str().unwrap(), c["data_type"].as_str().unwrap()))
        .collect();
    assert_eq!(
        landed,
        vec![("trainer", "VARCHAR"), ("email", "VARCHAR"), ("badges", "BIGINT")],
        "the excluded column never reached the warehouse"
    );
    let email = columns[1];
    assert_eq!(
        email["description"],
        "Where we write to them. A salted SHA-256 of the source value."
    );
    assert!(email["pii"].is_null(), "a hash is not readable personal data: {email}");
    assert_eq!(columns[0]["pii"], "name");
}

#[test]
fn a_strict_pipeline_stops_at_the_plan_when_personal_data_is_undecided() {
    let dir = tempfile::tempdir().unwrap();
    project_with_personal_data(dir.path(), "        hash: [email]\n");
    let doc = json(haul(dir.path()).args(["plan", "files_to_local"]), 3);
    assert_eq!(doc["error"]["code"], "validation");
    let message = doc["error"]["message"].as_str().unwrap();
    assert!(message.contains("trainer, born_on"), "{message}");
    assert!(doc["error"]["fix"].as_str().unwrap().contains("allow_pii"));

    // Settings that contradict each other fail when the file is read.
    project_with_personal_data(dir.path(), "        select: [trainer]\n        exclude: [email]\n");
    let doc = json(haul(dir.path()).args(["plan", "files_to_local"]), 3);
    assert_eq!(doc["error"]["code"], "config");
    assert!(
        doc["error"]["message"]
            .as_str()
            .unwrap()
            .contains("stream trainers: `select` and `exclude` are both set"),
        "{doc}"
    );
}

#[test]
fn detect_deletes_is_refused_where_it_cannot_hold() {
    let dir = tempfile::tempdir().unwrap();
    let project = |settings: &str| {
        project_with_files(dir.path());
        let path = dir.path().join("haul.yaml");
        let config = std::fs::read_to_string(&path).unwrap();
        let streams = format!("    destination: local\n    streams: {{ trainers: {{ {settings} }} }}\n");
        let changed = config.replacen("    destination: local\n", &streams, 1);
        assert_ne!(config, changed, "{config}");
        std::fs::write(&path, changed).unwrap();
    };
    let plan = |code: i32| json(haul(dir.path()).args(["plan", "files_to_local"]), code);

    project("detect_deletes: sometimes");
    let doc = plan(3);
    let message = doc["error"]["message"].as_str().unwrap();
    assert!(message.contains("always, never or a duration"), "{message}");

    // A file cannot list its keys, and saying nothing would be trusted.
    project("mode: incremental, cursor: joined_on, primary_key: [trainer], detect_deletes: 24h");
    let doc = plan(3);
    assert_eq!(doc["error"]["code"], "validation");
    assert!(
        doc["error"]["fix"]
            .as_str()
            .unwrap()
            .contains("full_refresh_every: 24h"),
        "{doc}"
    );

    project("mode: incremental, cursor: joined_on, primary_key: [trainer]");
    let stream = plan(0)["streams"][0].clone();
    assert_eq!(stream["lists_keys"], false);
    assert!(stream.get("deletes_every_seconds").is_none(), "{stream}");

    project("mode: full_refresh");
    assert_eq!(
        plan(0)["streams"][0]["deletes_every_seconds"],
        0,
        "each full read finds them"
    );
    let run = json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    assert_eq!(run["streams"][0]["deletes_checked"], true, "{run}");
}

#[test]
fn a_csv_path_that_holds_no_files_says_what_a_path_can_be() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    std::fs::remove_file(dir.path().join("data/trainers.csv")).unwrap();

    let doc = json(haul(dir.path()).args(["discover", "files"]), 3);
    assert_eq!(doc["error"]["code"], "config");
    assert!(
        doc["error"]["fix"].as_str().unwrap().contains("*.csv"),
        "the fix names what a path can be: {doc}"
    );
}

#[test]
fn model_selectors_read_the_lineage() {
    let dir = tempfile::tempdir().unwrap();
    project_with_models(dir.path());
    let names = |doc: &Value| {
        doc["models"]["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["name"].as_str().unwrap().to_string())
            .collect::<Vec<String>>()
    };

    let all = json(haul(dir.path()).args(["models", "list"]), 0);
    assert_eq!(names(&all), vec!["identity", "overview"]);
    let upstream = json(haul(dir.path()).args(["models", "list", "-s", "+overview"]), 0);
    assert_eq!(names(&upstream), vec!["identity", "overview"]);
    let one = json(haul(dir.path()).args(["models", "list", "--select", "identity"]), 0);
    assert_eq!(names(&one), vec!["identity"]);
    let from_source = json(haul(dir.path()).args(["models", "list", "-s", "source:clerk+"]), 0);
    assert_eq!(names(&from_source), vec!["identity", "overview"]);
    let kept = json(haul(dir.path()).args(["models", "list", "--exclude", "identity"]), 0);
    assert_eq!(names(&kept), vec!["overview"]);

    let typo = json(haul(dir.path()).args(["build", "-s", "identy"]), 3);
    assert!(
        typo["error"]["fix"]
            .as_str()
            .unwrap()
            .contains("Did you mean identity?")
    );
}

#[test]
fn models_compile_without_a_warehouse() {
    let dir = tempfile::tempdir().unwrap();
    project_with_models(dir.path());
    let doc = json(haul(dir.path()).args(["models", "compile", "-s", "overview"]), 0);
    let model = &doc["models"][0];
    assert_eq!(model["name"], "overview");
    assert_eq!(model["materialized"], "view");
    assert!(
        model["sql"].as_str().unwrap().contains(r#""analytics"."identity""#),
        "{doc}"
    );
    assert_eq!(model["reads"][0], "analytics.identity");
}

#[test]
fn renamed_commands_name_the_verb_that_replaced_them() {
    let dir = tempfile::tempdir().unwrap();
    for (typed, was, fix, now) in [
        (
            vec!["run", "app_to_local"],
            "haul run moved",
            "haul sync <pipeline>",
            "haul sync app_to_local",
        ),
        (
            vec!["models", "run", "-s", "org_overview"],
            "haul models run moved",
            "haul build",
            "haul build -s org_overview",
        ),
        (
            vec!["context", "search", "mcp", "calls"],
            "haul context moved",
            "haul search",
            "haul search mcp calls",
        ),
    ] {
        let doc = json(haul(dir.path()).args(&typed), 3);
        assert_eq!(doc["error"]["code"], "validation", "{doc}");
        assert_eq!(doc["error"]["message"], was, "the error names what was typed: {doc}");
        assert!(doc["error"]["fix"].as_str().unwrap().contains(fix), "{doc}");
        assert_eq!(doc["error"]["next_actions"][0], now, "{doc}");
    }
}

#[test]
fn history_keeps_every_run_and_previews_leave_no_trace() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());

    // A warehouse nothing has run in has an empty history, not an error.
    json(haul(dir.path()).args(["sync", "files_to_local", "--limit", "1"]), 0);
    let preview = json(haul(dir.path()).arg("history"), 0);
    assert_eq!(preview["runs"], serde_json::json!([]), "a preview is not a run");

    json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    json(haul(dir.path()).args(["sync", "files_to_local"]), 0);

    let doc = json(haul(dir.path()).arg("history"), 0);
    let runs = doc["runs"].as_array().unwrap();
    let synced: Vec<&Value> = runs.iter().filter(|r| r["kind"] == "sync").collect();
    let built = runs.iter().filter(|r| r["kind"] == "model").count();
    assert_eq!(
        (synced.len(), built),
        (2, 2),
        "two syncs, each rebuilding the model: {doc}"
    );
    assert_eq!(synced[0]["schema"], "files", "{doc}");
    assert_eq!(synced[0]["table"], "trainers", "{doc}");
    assert_eq!(synced[0]["rows_written"], 2, "{doc}");
    assert_ne!(synced[0]["run_id"], synced[1]["run_id"], "{doc}");
    assert!(
        synced[0]["started_at"].as_str() > synced[1]["started_at"].as_str(),
        "newest first: {doc}"
    );

    let doc = json(haul(dir.path()).args(["history", "--failed"]), 0);
    assert_eq!(doc["runs"], serde_json::json!([]), "nothing failed: {doc}");
    let doc = json(haul(dir.path()).args(["history", "--pipeline", "files_to_locl"]), 3);
    assert_eq!(doc["ok"], false, "a misspelled pipeline is an error: {doc}");
}

#[test]
fn a_pipeline_that_cannot_start_is_recorded_until_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    json(haul(dir.path()).args(["sync", "files_to_local"]), 0);

    // The source is gone, so the run fails before it reaches a stream.
    let config = dir.path().join("haul.yaml");
    let good = std::fs::read_to_string(&config).unwrap();
    let data = dir.path().join("data");
    let moved = dir.path().join("moved");
    assert!(data.exists(), "the project reads ./data: {good}");
    std::thread::sleep(std::time::Duration::from_millis(1100));
    std::fs::rename(&data, &moved).unwrap();
    haul(dir.path()).args(["sync", "files_to_local"]).assert().failure();

    let doc = json(haul(dir.path()).args(["history", "--failed"]), 0);
    let failure = &doc["runs"][0];
    assert_eq!(failure["pipeline"], "files_to_local", "{doc}");
    assert!(failure["stream"].is_null(), "it reached no stream: {doc}");
    assert!(
        failure["error"].is_string() && failure["error_code"].is_string(),
        "{doc}"
    );
    let doc = json(haul(dir.path()).arg("status"), 0);
    assert_eq!(
        doc["pipelines"][0]["failed_to_start"]["error"], failure["error"],
        "status says so too: {doc}"
    );

    std::thread::sleep(std::time::Duration::from_millis(1100));
    std::fs::rename(&moved, &data).unwrap();
    json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    let doc = json(haul(dir.path()).arg("status"), 0);
    assert!(
        doc["pipelines"][0]["failed_to_start"].is_null(),
        "a run that starts clears it: {doc}"
    );
}

/// A project with every kind of test in it, some of which fail.
fn project_with_tests(dir: &Path) {
    project_with_files(dir);
    let config = std::fs::read_to_string(dir.join("haul.yaml")).unwrap().replace(
        "    destination: local\nmodels:",
        "    destination: local\n    streams:\n      trainers:\n        primary_key: [trainer]\n        \
         columns:\n          region:\n            values: [kanto]\nmodels:",
    );
    std::fs::write(dir.join("haul.yaml"), config).unwrap();
    std::fs::create_dir_all(dir.join("models/marts")).unwrap();
    std::fs::write(
        dir.join("models/marts/top_regions.sql"),
        "select region from {{ ref('badges_by_region') }}\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("models/schema.yml"),
        r#"version: 2
models:
  - name: badges_by_region
    description: Badges per region.
    config:
      tags: [daily]
    columns:
      - name: region
        description: Where the trainer is from.
        data_tests:
          - unique
          - not_null
          - accepted_values:
              arguments:
                values: [kanto]
      - name: badges
        tests:
          - at_least:
              min: 6
              config:
                severity: warn
          - not_nul
  - name: top_regions
    columns:
      - name: region
        data_tests:
          - relationships:
              arguments:
                to: ref('badges_by_region')
                field: region
"#,
    )
    .unwrap();
    std::fs::create_dir_all(dir.join("tests/generic")).unwrap();
    std::fs::write(
        dir.join("tests/generic/at_least.sql"),
        "{% test at_least(model, column_name, min=0) %}\n\
         select * from {{ model }} where {{ column_name }} < {{ min }}\n{% endtest %}\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("tests/nobody_joined_late.sql"),
        "{{ config(severity='warn') }}\n\
         select * from {{ source('files', 'trainers') }} where joined_on > date '2026-02-01' -- the cutoff\n",
    )
    .unwrap();
}

#[test]
fn tests_come_from_metadata_yaml_and_sql() {
    let dir = tempfile::tempdir().unwrap();
    project_with_tests(dir.path());
    json(haul(dir.path()).args(["sync", "files_to_local"]), 0);

    let doc = json(haul(dir.path()).arg("test"), 1);
    let result = |name: &str| {
        doc["tests"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == name)
            .unwrap_or_else(|| panic!("no test {name}: {doc:#}"))
    };
    let status = |name: &str| {
        (
            result(name)["status"].as_str().unwrap(),
            result(name)["failures"].as_u64(),
        )
    };
    // Written in YAML.
    assert_eq!(status("unique_badges_by_region_region"), ("pass", Some(0)));
    assert_eq!(status("not_null_badges_by_region_region"), ("pass", Some(0)));
    assert_eq!(status("accepted_values_badges_by_region_region"), ("fail", Some(1)));
    assert_eq!(status("relationships_top_regions_region"), ("pass", Some(0)));
    // Defined in the project, and written as a query.
    assert_eq!(status("at_least_badges_by_region_badges"), ("warn", Some(1)));
    assert_eq!(status("nobody_joined_late"), ("warn", Some(1)));
    // Derived from what haul.yaml says about the synced table.
    assert_eq!(status("unique_files_trainers_trainer"), ("pass", Some(0)));
    assert_eq!(status("not_null_files_trainers_trainer"), ("pass", Some(0)));
    assert_eq!(status("accepted_values_files_trainers_region"), ("warn", Some(1)));
    // A test that does not exist is reported, and hides none of the others.
    let typo = result("not_nul_badges_by_region_badges");
    assert_eq!(typo["status"], "error", "{doc:#}");
    assert_eq!(typo["error"]["fix"], "Did you mean not_null?", "{doc:#}");
    let counts = ["passed", "warned", "failed", "errored"].map(|c| doc[c].as_u64().unwrap());
    assert_eq!(counts, [5, 3, 1, 1], "{doc:#}");

    // The query is there to look at the rows; the rows themselves are not.
    let failed = result("accepted_values_badges_by_region_region");
    assert!(failed["sql"].as_str().unwrap().contains("NOT IN ('kanto')"), "{failed}");
    assert!(!doc.to_string().contains("johto"), "a report carries no data: {doc:#}");

    let history = json(haul(dir.path()).args(["history", "--failed"]), 0);
    let kept: Vec<&str> = history["runs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["kind"] == "test")
        .map(|r| r["status"].as_str().unwrap())
        .collect();
    assert_eq!(kept.len(), 5, "what warned, failed and could not run: {history:#}");
    let syncs = json(haul(dir.path()).args(["history", "--kind", "sync"]), 0);
    assert_eq!(syncs["runs"].as_array().unwrap().len(), 1, "{syncs:#}");
    let described = json(haul(dir.path()).args(["describe", "badges_by_region"]), 0);
    assert_eq!(described["table"]["description"], "Badges per region.", "{described:#}");
}

#[test]
fn one_file_that_cannot_be_read_hides_no_other_test() {
    let dir = tempfile::tempdir().unwrap();
    project_with_tests(dir.path());
    json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    let tests = dir.path().join("tests");
    std::fs::write(tests.join("helper.sql"), "{% macro one() %} 1 {% endmacro %}\n").unwrap();
    std::fs::write(
        tests.join("capped.sql"),
        "{{ config(error_if='>10') }} select * from {{ ref('badges_by_region') }}\n",
    )
    .unwrap();
    std::fs::write(
        tests.join("commented.sql"),
        "{# {% if %} in a comment is no template code #}\nselect * from {{ ref('badges_by_region') }} where badges < 0;\n",
    )
    .unwrap();
    let doc = json(haul(dir.path()).arg("test"), 1);
    let status = |name: &str| {
        doc["tests"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == name)
            .map(|t| t["status"].as_str().unwrap().to_string())
    };
    assert_eq!(status("helper").as_deref(), Some("error"), "{doc:#}");
    assert_eq!(status("capped").as_deref(), Some("error"), "{doc:#}");
    assert_eq!(status("commented").as_deref(), Some("pass"), "{doc:#}");
    assert_eq!(doc["passed"], 6, "{doc:#}");
}

#[test]
fn a_written_test_replaces_the_derived_one_and_can_switch_it_off() {
    let dir = tempfile::tempdir().unwrap();
    project_with_tests(dir.path());
    json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    std::fs::write(
        dir.path().join("models/sources.yml"),
        "sources:\n  - name: files\n    tables:\n      - name: trainers\n        columns:\n          \
         - name: trainer\n            data_tests:\n              - unique: { name: one_row_each }\n          \
         - name: region\n            data_tests:\n              \
         - accepted_values: { arguments: { values: [kanto] }, config: { enabled: false } }\n",
    )
    .unwrap();
    let doc = json(haul(dir.path()).args(["test", "-s", "source:files"]), 0);
    let mut names: Vec<&str> = doc["tests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        ["nobody_joined_late", "not_null_files_trainers_trainer", "one_row_each"]
    );
}

#[test]
fn an_append_stream_may_repeat_its_key() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    let config = std::fs::read_to_string(dir.path().join("haul.yaml")).unwrap().replace(
        "    destination: local\nmodels:",
        "    destination: local\n    streams:\n      trainers:\n        primary_key: [trainer]\n        \
         write: append\nmodels:",
    );
    std::fs::write(dir.path().join("haul.yaml"), config).unwrap();
    for _ in 0..2 {
        json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    }
    let described = json(haul(dir.path()).args(["describe", "files.trainers"]), 0);
    assert_eq!(described["table"]["append_only"], true, "{described:#}");
    let doc = json(haul(dir.path()).arg("test"), 0);
    assert_eq!(doc["passed"], 1, "present, and not unique by design: {doc:#}");
}

#[test]
fn tests_are_selected_by_model_source_and_name() {
    let dir = tempfile::tempdir().unwrap();
    project_with_tests(dir.path());
    json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    let names = |args: &[&str], code: i32| -> Vec<String> {
        let doc = json(haul(dir.path()).arg("test").args(args), code);
        let mut names: Vec<String> = doc["tests"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect();
        names.sort();
        names
    };
    assert_eq!(names(&["-s", "top_regions"], 0), ["relationships_top_regions_region"]);
    assert_eq!(
        names(&["-s", "source:files", "--exclude", "nobody_joined_late"], 0),
        [
            "accepted_values_files_trainers_region",
            "not_null_files_trainers_trainer",
            "unique_files_trainers_trainer"
        ]
    );
    assert_eq!(names(&["-s", "nobody_joined_late"], 0), ["nobody_joined_late"]);
    assert_eq!(names(&["-s", "badges_by_region+"], 1).len(), 6);
    json(haul(dir.path()).args(["test", "-s", "top_region"]), 3);
    json(haul(dir.path()).args(["test", "-s", "source:clerk"]), 3);
}

#[test]
fn a_sync_whose_model_failed_is_not_ok() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    std::fs::write(
        dir.path().join("models/broken.sql"),
        "select no_such_column from {{ source('files', 'trainers') }}\n",
    )
    .unwrap();

    let doc = json(haul(dir.path()).args(["sync", "files_to_local"]), 1);
    assert_eq!(doc["ok"], false, "`ok` covers the sync and its models: {doc}");
    assert_eq!(doc["streams"][0]["status"], "ok", "the data still landed: {doc}");
    assert_eq!(doc["models"]["ok"], false, "{doc}");
}

#[test]
fn status_reads_the_project_without_running_anything() {
    let dir = tempfile::tempdir().unwrap();
    project_with_models(dir.path());
    // A model that reads nothing builds without a source, so the warehouse and
    // its catalog exist with no network and no credentials.
    std::fs::write(dir.path().join("models").join("constant.sql"), "select 1 as n\n").unwrap();
    let built = json(haul(dir.path()).args(["build", "-s", "constant"]), 0);
    assert_eq!(built["models"][0]["status"], "ok", "{built}");

    let doc = json(haul(dir.path()).arg("status"), 0);
    let pipelines = doc["pipelines"].as_array().unwrap();
    let clerk = pipelines
        .iter()
        .find(|p| p["pipeline"] == "clerk_to_local")
        .expect("every pipeline that lands here is listed");
    assert!(clerk["last_synced_at"].is_null(), "nothing has synced yet: {doc}");
    let model = doc["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["model"] == "analytics.constant")
        .expect("the model it just built");
    assert!(model["built_at"].is_string(), "{doc}");
    assert_eq!(model["stale"], false, "nothing upstream has synced since: {doc}");
}

#[test]
fn status_reports_a_stream_whose_last_run_failed() {
    use haul_core::state::StreamState;

    let dir = tempfile::tempdir().unwrap();
    project_with_models(dir.path());
    std::fs::write(dir.path().join("models").join("constant.sql"), "select 1 as n\n").unwrap();
    json(haul(dir.path()).args(["build", "-s", "constant"]), 0);

    // What a failed sync leaves behind, written the way the run path writes it.
    let landed_at = chrono::DateTime::parse_from_rfc3339("2026-09-19T14:02:11Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    {
        let warehouse = dir.path().join("haul.duckdb");
        let dest = haul_dest_duckdb::DuckDbDestination::open(warehouse.to_str().unwrap()).unwrap();
        let landed = StreamState {
            last_run_at: Some(landed_at),
            ..Default::default()
        };
        let failed = landed.failed(
            chrono::Utc::now(),
            &haul_core::error::HaulError::load("connection refused"),
        );
        haul_core::destination::Destination::state(&dest)
            .expect("duckdb keeps state")
            .save_stream("app_to_local", "public.requests", &failed)
            .unwrap();
    }

    let doc = json(haul(dir.path()).arg("status"), 0);
    let app = doc["pipelines"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["pipeline"] == "app_to_local")
        .expect("the pipeline is listed");
    assert_eq!(app["failing"][0]["stream"], "public.requests", "{doc}");
    assert_eq!(app["failing"][0]["error"], "connection refused", "{doc}");
    assert_eq!(
        app["last_synced_at"], "2026-09-19T14:02:11Z",
        "the failure wrote the row; freshness is still the last run that landed: {doc}"
    );
    let clerk = doc["pipelines"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["pipeline"] == "clerk_to_local")
        .unwrap();
    assert!(
        clerk["failing"].is_null(),
        "a pipeline with no failures says nothing: {doc}"
    );
}

#[test]
fn lineage_is_one_graph_for_an_agent_and_a_file_for_a_person() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    json(haul(dir.path()).arg("build"), 0);

    // For an agent: every node with its state, every arrow.
    let doc = json(haul(dir.path()).arg("lineage"), 0);
    assert!(doc["generated_at"].is_string(), "{doc}");
    assert_eq!(doc["counts"]["sources"], 1, "{doc}");
    assert_eq!(doc["counts"]["models"], 1, "{doc}");
    let nodes = doc["nodes"].as_array().unwrap();
    let source = nodes.iter().find(|n| n["id"] == "source:files").expect("the source");
    assert_eq!(source["source_kind"], "csv", "haul.yaml says what the source is: {doc}");
    let model = nodes
        .iter()
        .find(|n| n["id"] == "analytics.badges_by_region")
        .expect("the model");
    assert_eq!(model["state"], "ok", "{doc}");
    let edges = doc["edges"].as_array().unwrap();
    let has = |from: &str, to: &str| edges.iter().any(|e| e["from"] == from && e["to"] == to);
    assert!(has("source:files", "files.trainers"), "{doc}");
    assert!(has("files.trainers", "analytics.badges_by_region"), "{doc}");

    // For a pull request: a flowchart GitHub draws, narrowed to one model.
    let written = json(
        haul(dir.path()).args(["lineage", "badges_by_region", "--out", "lineage.md"]),
        0,
    );
    assert_eq!(written["format"], "markdown", "{written}");
    assert_eq!(written["focus"], "analytics.badges_by_region", "{written}");
    let markdown = std::fs::read_to_string(dir.path().join("lineage.md")).unwrap();
    assert!(markdown.contains("```mermaid\nflowchart LR\n"), "{markdown}");
    assert!(markdown.contains("analytics.badges_by_region"), "{markdown}");

    // For a person: one page with the graph in it and nothing left to fetch.
    let written = json(haul(dir.path()).args(["lineage", "--out", "lineage.html"]), 0);
    assert_eq!(written["format"], "html", "{written}");
    let html = std::fs::read_to_string(dir.path().join("lineage.html")).unwrap();
    assert!(
        html.contains("\"id\":\"analytics.badges_by_region\""),
        "the graph is in the page"
    );
    assert!(!html.contains("__HAUL_LINEAGE__"), "the placeholder is gone");

    // A name that does not say what to write is refused before anything is read.
    let refused = json(haul(dir.path()).args(["lineage", "--out", "lineage.png"]), 3);
    assert!(refused["error"]["fix"].as_str().unwrap().contains(".md"), "{refused}");
    // A table that does not exist gets the same suggestion describe gives.
    let missing = json(haul(dir.path()).args(["lineage", "badges_per_region"]), 3);
    assert!(
        missing["error"]["fix"]
            .as_str()
            .unwrap()
            .contains("analytics.badges_by_region"),
        "{missing}"
    );
}

#[test]
fn man_pages_cover_every_command() {
    let dir = tempfile::tempdir().unwrap();
    haul(dir.path()).args(["man", "man1"]).assert().success();
    for page in [
        "haul.1",
        "haul-sync.1",
        "haul-build.1",
        "haul-connector-test.1",
        "haul-completions.1",
    ] {
        assert!(dir.path().join("man1").join(page).exists(), "{page}");
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A webhook on this machine that keeps what it is sent.
struct Webhook {
    url: String,
    bodies: std::sync::Arc<std::sync::Mutex<Vec<Value>>>,
}

impl Webhook {
    fn open() -> Self {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/services/SECRET", listener.local_addr().unwrap());
        let bodies = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = bodies.clone();
        std::thread::spawn(move || {
            for connection in listener.incoming() {
                let mut connection = connection.unwrap();
                let mut reader = BufReader::new(connection.try_clone().unwrap());
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = n.trim().parse().unwrap();
                    }
                    if line.trim().is_empty() {
                        break;
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                kept.lock().unwrap().push(serde_json::from_slice(&body).unwrap());
                connection
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                    .unwrap();
            }
        });
        Self { url, bodies }
    }

    /// What arrived since the last look, as each message's text.
    fn messages(&self) -> Vec<String> {
        let bodies = std::mem::take(&mut *self.bodies.lock().unwrap());
        bodies.iter().map(|b| b["text"].as_str().unwrap().to_string()).collect()
    }
}

fn add_alerts(dir: &Path, more: &str) {
    let path = dir.join("haul.yaml");
    let config = std::fs::read_to_string(&path).unwrap();
    std::fs::write(
        path,
        format!("{config}\nalerts:\n  url: ${{secret:HAUL_ALERTS_URL}}\n{more}"),
    )
    .unwrap();
}

#[test]
fn an_alert_says_what_broke_once_and_when_it_works_again() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    add_alerts(dir.path(), "");
    let webhook = Webhook::open();
    let run = |args: &[&str], code: i32| {
        json(haul(dir.path()).args(args).env("HAUL_ALERTS_URL", &webhook.url), code);
        webhook.messages()
    };
    assert_eq!(
        run(&["sync", "files_to_local"], 0),
        [""; 0],
        "nothing broke, nothing to say"
    );

    let (data, away) = (dir.path().join("data"), dir.path().join("away"));
    std::fs::rename(&data, &away).unwrap();
    let first = run(&["sync", "files_to_local"], 3);
    assert_eq!(first.len(), 1, "{first:?}");
    assert!(
        first[0].starts_with("haul: 1 broke") && first[0].contains("- files_to_local did not start: "),
        "{first:?}"
    );
    assert_eq!(run(&["sync", "files_to_local"], 3), [""; 0], "people know already");
    assert_eq!(run(&["sync", "--all"], 3), [""; 0]);
    std::fs::rename(&away, &data).unwrap();
    let fixed = run(&["sync", "--all"], 0);
    assert!(
        fixed.len() == 1 && fixed[0].contains("Fixed:\n- files_to_local starts again"),
        "{fixed:?}"
    );

    // A model that breaks after a sync, then a file no model can be read past.
    let model = dir.path().join("models/badges_by_region.sql");
    let good = std::fs::read_to_string(&model).unwrap();
    std::fs::write(&model, "select nothing_here from {{ source('files', 'trainers') }}").unwrap();
    let broke = run(&["sync", "files_to_local"], 1);
    assert!(
        broke.len() == 1 && broke[0].contains("- model analytics.badges_by_region: "),
        "{broke:?}"
    );
    std::fs::write(&model, "select 1 from {{ var('x') }}").unwrap();
    let stopped = run(&["build"], 3);
    assert!(
        stopped.len() == 1 && stopped[0].contains("- the models could not be built: "),
        "{stopped:?}"
    );
    assert_eq!(run(&["build"], 3), [""; 0]);
    std::fs::write(&model, good).unwrap();
    let fixed = run(&["build"], 0);
    assert!(fixed.len() == 1 && fixed[0].starts_with("haul: 2 fixed"), "{fixed:?}");

    std::fs::create_dir_all(dir.path().join("tests")).unwrap();
    std::fs::write(
        dir.path().join("tests/nobody.sql"),
        "select * from {{ source('files', 'trainers') }}",
    )
    .unwrap();
    let failed = run(&["test"], 1);
    assert!(
        failed.len() == 1 && failed[0].contains("- test nobody: found "),
        "{failed:?}"
    );
    assert_eq!(run(&["test", "-s", "typo"], 3), [""; 0], "a typo is not news");
    assert_eq!(
        run(&["sync", "files_to_local", "--limit", "1"], 0),
        [""; 0],
        "nor is a preview"
    );
}

#[test]
fn a_failed_check_for_deleted_rows_shows_until_one_works() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    add_alerts(dir.path(), "");
    let webhook = Webhook::open();
    let sync = || {
        json(
            haul(dir.path())
                .args(["sync", "files_to_local"])
                .env("HAUL_ALERTS_URL", &webhook.url),
            0,
        );
        webhook.messages()
    };
    let status = || json(haul(dir.path()).arg("status"), 0)["pipelines"][0].clone();
    assert_eq!(sync(), [""; 0]);
    assert!(status().get("deletes_failing").is_none(), "{}", status());

    // As a run writes it when the source refuses to list its keys.
    duckdb::Connection::open(dir.path().join("haul.duckdb"))
        .unwrap()
        .execute_batch(
            "INSERT INTO _haul.runs (run_id, kind, pipeline, stream, schema_name, table_name, status, started_at, error) \
             SELECT run_id, 'deletes', pipeline, stream, schema_name, table_name, 'failed', started_at, 'statement timeout' \
             FROM _haul.runs WHERE kind = 'sync' AND stream = 'trainers'",
        )
        .unwrap();
    let failing = status();
    assert_eq!(failing["deletes_failing"][0]["stream"], "trainers", "{failing}");
    assert_eq!(failing["deletes_failing"][0]["error"], "statement timeout");
    assert!(failing.get("failing").is_none(), "the rows landed: {failing}");
    let listed = json(haul(dir.path()).args(["history", "--kind", "deletes"]), 0);
    assert_eq!(listed["runs"].as_array().unwrap().len(), 1, "{listed}");

    let fixed = sync();
    assert!(
        fixed.len() == 1 && fixed[0].contains("Fixed:\n- files_to_local / trainers, deletes"),
        "{fixed:?}"
    );
    assert!(status().get("deletes_failing").is_none(), "{}", status());
    assert_eq!(sync(), [""; 0], "told once");
}

#[test]
fn every_failing_run_is_told_when_asked() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    add_alerts(dir.path(), "  when: every\n");
    std::fs::rename(dir.path().join("data"), dir.path().join("away")).unwrap();
    let webhook = Webhook::open();
    for expected in ["1 broke", "1 still failing"] {
        json(
            haul(dir.path())
                .args(["sync", "files_to_local"])
                .env("HAUL_ALERTS_URL", &webhook.url),
            3,
        );
        let sent = webhook.messages();
        assert!(sent.len() == 1 && sent[0].contains(expected), "{sent:?}");
    }
}

#[test]
fn alerts_that_cannot_be_sent_change_nothing_but_say_so() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    add_alerts(dir.path(), "");
    std::fs::rename(dir.path().join("data"), dir.path().join("away")).unwrap();
    haul(dir.path())
        .args(["sync", "files_to_local"])
        .env_remove("HAUL_ALERTS_URL")
        .assert()
        .code(3)
        .stderr(contains("nobody was told about this run"))
        .stderr(contains("HAUL_ALERTS_URL"));
    let doc = json(haul(dir.path()).arg("doctor").env_remove("HAUL_ALERTS_URL"), 1);
    let alerts = doc["checks"].as_array().unwrap().iter().find(|c| c["name"] == "alerts");
    assert_eq!(alerts.unwrap()["ok"], false, "{doc:#}");
}

#[test]
fn alerts_test_sends_one_message_and_never_shows_the_address() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    json(haul(dir.path()).args(["alerts", "test"]), 3);
    add_alerts(dir.path(), "");
    let webhook = Webhook::open();
    let doc = json(
        haul(dir.path())
            .args(["alerts", "test"])
            .env("HAUL_ALERTS_URL", &webhook.url),
        0,
    );
    assert_eq!(doc["sent_to"], "127.0.0.1");
    assert!(!doc.to_string().contains("SECRET"), "{doc}");
    assert_eq!(webhook.messages().len(), 1);

    let path = dir.path().join("haul.yaml");
    let config = std::fs::read_to_string(&path).unwrap();
    std::fs::write(
        &path,
        config.replace("${secret:HAUL_ALERTS_URL}", "https://hooks.slack.com/services/SECRET"),
    )
    .unwrap();
    let doc = json(haul(dir.path()).args(["models", "list"]), 3);
    assert!(
        doc["error"]["message"]
            .as_str()
            .unwrap()
            .contains("must be a reference"),
        "{doc}"
    );
    assert!(!doc.to_string().contains("SECRET"), "{doc}");
    std::fs::write(&path, config.replace("\nalerts:", "\nalert:")).unwrap();
    let doc = json(haul(dir.path()).args(["models", "list"]), 3);
    assert!(
        doc["error"]["fix"]
            .as_str()
            .unwrap()
            .starts_with("Did you mean `alerts`?"),
        "{doc}"
    );
}

/// Without its salt a pipeline stops after the plan and before any stream.
#[test]
fn a_run_that_stops_before_its_streams_is_recorded_and_told() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    let path = dir.path().join("haul.yaml");
    let config = std::fs::read_to_string(&path).unwrap();
    let salted = config.replace(
        "    destination: local\n",
        "    destination: local\n    hash_salt: ${secret:HAUL_TEST_NO_SUCH_SALT}\n    streams:\n      trainers:\n        hash: [trainer]\n",
    );
    assert_ne!(salted, config);
    std::fs::write(&path, salted).unwrap();
    add_alerts(dir.path(), "");
    let webhook = Webhook::open();
    json(
        haul(dir.path())
            .args(["sync", "files_to_local"])
            .env("HAUL_ALERTS_URL", &webhook.url),
        2,
    );
    let sent = webhook.messages();
    assert!(
        sent.len() == 1
            && sent[0].contains("- files_to_local did not start: ")
            && sent[0].contains("HAUL_TEST_NO_SUCH_SALT"),
        "{sent:?}"
    );
    let history = json(haul(dir.path()).args(["history", "--failed"]), 0);
    assert_eq!(history["runs"].as_array().unwrap().len(), 1, "{history:#}");
}

/// The report is out before the alert is, so stopping haul in between must not
/// add a second document.
#[cfg(unix)]
#[test]
fn stopping_while_an_alert_is_sent_leaves_one_document() {
    use std::io::Read;
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    add_alerts(dir.path(), "");
    std::fs::write(
        dir.path().join("models/badges_by_region.sql"),
        "select nothing_here from {{ source('files', 'trainers') }}",
    )
    .unwrap();
    // Takes the connection and never answers.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_haul"))
        .current_dir(dir.path())
        .args(["sync", "files_to_local", "--json"])
        .env("HAUL_ALERTS_URL", format!("http://{}/", silent.local_addr().unwrap()))
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let _connection = silent.accept().unwrap();
    let pid = child.id().to_string();
    assert!(
        std::process::Command::new("kill")
            .args(["-INT", &pid])
            .status()
            .unwrap()
            .success()
    );
    let mut out = String::new();
    child.stdout.take().unwrap().read_to_string(&mut out).unwrap();
    child.wait().unwrap();
    let doc: Value = serde_json::from_str(&out).unwrap_or_else(|e| panic!("{e}: {out}"));
    assert_eq!(doc["ok"], false);
    assert!(doc["models"].is_object(), "{doc:#}");
}

#[test]
fn a_stream_the_pipeline_does_not_have_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    add_alerts(dir.path(), "");
    let webhook = Webhook::open();
    let sync = |stream: &str, code: i32| {
        json(
            haul(dir.path())
                .args(["sync", "files_to_local", "--stream", stream])
                .env("HAUL_ALERTS_URL", &webhook.url),
            code,
        )
    };
    let doc = sync("trainer", 3);
    assert_eq!(doc["error"]["fix"], "Did you mean `trainers`?", "{doc:#}");
    assert_eq!(webhook.messages(), [""; 0], "a typo is not news");
    let doc = sync("trainers", 0);
    assert_eq!(doc["streams"].as_array().unwrap().len(), 1, "{doc:#}");
}

/// The first column of a query on the project's warehouse, as text.
fn warehouse_rows(dir: &Path, sql: &str) -> Vec<String> {
    let conn = duckdb::Connection::open(dir.join("haul.duckdb")).unwrap();
    let mut stmt = conn.prepare(sql).unwrap();
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.map(|r| r.unwrap()).collect()
}

#[test]
fn an_incremental_model_follows_the_table_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    std::fs::remove_file(dir.path().join("models/badges_by_region.sql")).unwrap();
    std::fs::write(
        dir.path().join("models/roster.sql"),
        "{{ config(materialized='incremental', unique_key='_haul_id') }}\n\
         select _haul_id, trainer, badges, _haul_deleted as gone, _haul_synced as seen_at\n\
         from {{ source('files', 'trainers') }}\n\
         {% if is_incremental() %}\nwhere _haul_synced > (select coalesce(max(seen_at), '1970-01-01') from {{ this }})\n{% endif %}\n",
    )
    .unwrap();
    let first = json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    let built = &first["models"]["models"][0];
    assert_eq!(
        (&built["materialized"], &built["rows"]),
        (&"incremental".into(), &2.into()),
        "{first:#}"
    );
    assert!(
        built.get("rows_loaded").is_none(),
        "the first build fills the table: {built:#}"
    );

    // Nothing new: nothing is brought, and nothing changes.
    let idle = json(haul(dir.path()).arg("build"), 0);
    assert_eq!(idle["models"][0]["rows_loaded"], 0, "{idle:#}");

    // Ben is gone and Cleo is new. Both reach the model through the sync.
    std::fs::write(
        dir.path().join("data/trainers.csv"),
        "trainer,region,badges,joined_on\nana,kanto,8,2026-01-14\ncleo,hoenn,2,2026-03-01\n",
    )
    .unwrap();
    let second = json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    let built = &second["models"]["models"][0];
    assert_eq!(
        (&built["status"], &built["rows"]),
        (&"ok".into(), &3.into()),
        "{second:#}"
    );
    let roster = warehouse_rows(
        dir.path(),
        "select trainer || ' ' || gone from analytics.roster order by all",
    );
    assert_eq!(roster, ["ana false", "ben true", "cleo false"]);

    let history = json(haul(dir.path()).args(["history", "--kind", "model"]), 0);
    let modes: Vec<&str> = history["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["mode"].as_str().unwrap())
        .collect();
    assert_eq!(modes, ["incremental", "incremental", "full refresh"]);

    let compiled = json(haul(dir.path()).args(["models", "compile"]), 0);
    let model = &compiled["models"][0];
    assert!(!model["sql"].as_str().unwrap().contains("where"), "{model:#}");
    assert!(
        model["incremental_sql"]
            .as_str()
            .unwrap()
            .contains(r#"from "analytics"."roster""#)
    );

    let rebuilt = json(haul(dir.path()).args(["build", "--full-refresh"]), 0);
    assert!(rebuilt["models"][0].get("rows_loaded").is_none(), "{rebuilt:#}");

    // Its key is known, so it is tested without writing a test.
    for args in [vec!["test"], vec!["test", "-s", "roster"]] {
        let tested = json(haul(dir.path()).args(args), 0);
        let names = tested["tests"].to_string();
        assert!(names.contains("unique_analytics_roster__haul_id"), "{tested:#}");
    }
}

#[test]
fn an_incremental_model_that_starts_empty_fills_later() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    let model = dir.path().join("models/badges_by_region.sql");
    let query = "{{ config(materialized='incremental', unique_key='_haul_id') }}\n\
                 select _haul_id, trainer, _haul_synced from {{ source('files', 'trainers') }} where WHICH\n\
                 {% if is_incremental() %}\n\
                 and _haul_synced > (select coalesce(max(_haul_synced), '1970-01-01') from {{ this }})\n{% endif %}";
    std::fs::write(&model, query.replace("WHICH", "false")).unwrap();
    let empty = json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    assert_eq!(empty["models"]["models"][0]["rows"], 0, "{empty:#}");
    std::fs::write(&model, query.replace("WHICH", "true")).unwrap();
    let filled = json(haul(dir.path()).arg("build"), 0);
    assert_eq!(filled["models"][0]["rows_loaded"], 2, "{filled:#}");
}

#[test]
fn diff_says_what_a_change_does_before_it_ships() {
    let dir = tempfile::tempdir().unwrap();
    project_with_files(dir.path());
    let models = dir.path().join("models");
    let write = |name: &str, sql: &str| std::fs::write(models.join(name), sql).unwrap();
    write(
        "roster.sql",
        "select trainer, badges from {{ source('files', 'trainers') }}",
    );
    write(
        "total.sql",
        "select 1 as one, sum(badges) as badges from {{ ref('roster') }}",
    );
    write(
        "models.yml",
        "models:\n  - name: roster\n    columns: [{ name: trainer, data_tests: [unique] }]\n",
    );
    json(haul(dir.path()).args(["sync", "files_to_local"]), 0);
    let find = |report: &Value, name: &str| {
        let all = report["diffs"].as_array().unwrap();
        all.iter().find(|d| d["before"] == name).unwrap().clone()
    };

    let unchanged = json(haul(dir.path()).arg("diff"), 0);
    assert_eq!(
        (&unchanged["ok"], &unchanged["same"]),
        (&true.into(), &true.into()),
        "{unchanged:#}"
    );

    write(
        "roster.sql",
        "select trainer, badges + 1 as badges from {{ source('files', 'trainers') }}",
    );
    write("later.sql", "select 1 as one");
    let changed = json(haul(dir.path()).arg("diff"), 0);
    assert_eq!((&changed["ok"], &changed["same"]), (&true.into(), &false.into()));
    let roster = find(&changed, "analytics.roster");
    assert_eq!(roster["key"], serde_json::json!(["trainer"]), "from its unique test");
    assert_eq!(
        (&roster["changed"], &roster["added"]),
        (&2.into(), &0.into()),
        "{roster:#}"
    );
    assert_eq!(roster["columns"][0]["name"], "badges");
    assert_eq!(
        find(&changed, "analytics.total")["status"],
        "differs",
        "it reads the new roster"
    );
    assert_eq!(find(&changed, "analytics.later")["status"], "new");
    let alone = json(haul(dir.path()).args(["diff", "-s", "total"]), 0);
    assert_eq!(alone["same"], true, "it reads the roster that is there");
    let again = json(haul(dir.path()).arg("diff"), 0);
    assert_eq!(again["same"], false, "nothing was written");

    let tables = json(haul(dir.path()).args(["diff", "files.trainers", "files.trainers"]), 0);
    assert_eq!(tables["same"], true, "{tables:#}");
    json(haul(dir.path()).args(["diff", "files.trainers"]), 3);
    json(haul(dir.path()).args(["diff", "--key", "trainer"]), 3);

    write("roster.sql", "select nope from {{ source('files', 'trainers') }}");
    let broken = json(haul(dir.path()).arg("diff"), 1);
    assert_eq!(broken["ok"], false);
    assert_eq!(find(&broken, "analytics.roster")["status"], "error");
    assert_eq!(find(&broken, "analytics.total")["status"], "skipped");
}
