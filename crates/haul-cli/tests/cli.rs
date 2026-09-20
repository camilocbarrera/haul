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
    doc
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
    let doc = json(haul(dir.path()).args(["run", "--no-such-flag"]), 3);
    assert_eq!(doc["ok"], false);
    assert_eq!(doc["error"]["code"], "validation");
    assert!(doc["error"]["message"].as_str().unwrap().contains("--no-such-flag"));
    assert!(doc["error"]["fix"].as_str().unwrap().starts_with("Usage: haul run"));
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
        let doc = json(haul(dir.path()).env_remove(secret).args(["run", pipeline]), 2);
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
    for name in ["clerk", "autumn"] {
        let manifest = repo_root().join(format!("connectors/{name}.yaml"));
        let doc = json(haul(dir.path()).arg("connector").arg("validate").arg(&manifest), 0);
        assert_eq!(doc["ok"], true, "{name}: {doc}");
    }
}

#[test]
fn connectors_replay_offline_without_secrets() {
    let dir = tempfile::tempdir().unwrap();
    // A copy, because a test run writes its schema snapshot next to the
    // manifest.
    let connectors = dir.path().join("connectors");
    copy_dir(&repo_root().join("connectors"), &connectors);
    let doc = json(
        haul(dir.path()).env_remove("CLERK_SECRET_KEY").args([
            "connector",
            "test",
            "connectors/clerk.yaml",
            "--http",
            "replay",
        ]),
        0,
    );
    assert_eq!(doc["ok"], true, "{doc}");
    assert!(
        doc["streams"].as_array().unwrap().iter().all(|s| s["status"] == "ok"),
        "{doc}"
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

#[test]
fn man_pages_cover_every_command() {
    let dir = tempfile::tempdir().unwrap();
    haul(dir.path()).args(["man", "man1"]).assert().success();
    for page in ["haul.1", "haul-run.1", "haul-connector-test.1", "haul-completions.1"] {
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
