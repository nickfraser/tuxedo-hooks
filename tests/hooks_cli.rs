#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn fixture(script_body: &str) -> (PathBuf, PathBuf) {
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("tuxedo-hooks-cli-hook-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create fixture directory");
    let todo = dir.join("todo.txt");
    std::fs::write(&todo, "").expect("seed todo file");
    let script = dir.join("hook");
    std::fs::write(&script, format!("#!/bin/sh\n{script_body}\n")).expect("write hook");
    let mut permissions = std::fs::metadata(&script)
        .expect("hook metadata")
        .permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script, permissions).expect("make hook executable");
    let config = dir.join("config/tuxedo-hooks/config.toml");
    std::fs::create_dir_all(config.parent().expect("config parent")).expect("create config dir");
    std::fs::write(
        &config,
        format!("hook.after_mutation = \"{}\"\n", script.display()),
    )
    .expect("write config");
    (dir, todo)
}

fn run_add(dir: &Path, todo: &Path) -> std::process::Output {
    run(dir, todo, &["add", "hooked task"])
}

fn run(dir: &Path, todo: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_tuxedo-hooks"))
        .arg("--json")
        .args(args)
        .env("TODO_FILE", todo)
        .env("DONE_FILE", dir.join("done.txt"))
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .output()
        .expect("run tuxedo-hooks")
}

#[test]
fn successful_hook_preserves_json_success() {
    let (dir, todo) = fixture("exit 0");
    let output = run_add(&dir, &todo);
    assert_eq!(output.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&output.stdout).contains("\"ok\":true"));
    assert!(output.stderr.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn failed_hook_preserves_json_and_returns_one() {
    let (dir, todo) =
        fixture("printf 'child output with hooked task'\nprintf 'child error' >&2\nexit 7");
    let output = run_add(&dir, &todo);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stdout).contains("\"ok\":true"));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("post-commit hook create failed"));
    assert!(stderr.contains("exited with status 7"));
    assert!(!stderr.contains("hooked task"));
    assert!(!String::from_utf8_lossy(&output.stdout).contains("child output"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hook_can_remove_the_added_row_without_breaking_json() {
    let (dir, todo) = fixture(": > \"$TUXEDO_HOOKS_TODO_FILE\"");
    let output = run_add(&dir, &todo);
    assert_eq!(output.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("\"ok\":true"));
    assert!(stdout.contains("hooked task"));
    assert!(output.stderr.is_empty());
    assert!(
        std::fs::read(&todo)
            .expect("read rewritten todo file")
            .is_empty()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hook_rewrite_stops_commands_that_have_more_task_numbers() {
    for args in [
        &["done", "2", "1"][..],
        &["depri", "2", "1"],
        &["--force", "del", "2", "1"],
    ] {
        let (dir, todo) = fixture("printf 'replacement\\n' > \"$TUXEDO_HOOKS_TODO_FILE\"");
        std::fs::write(&todo, "(A) first task\n(B) second task\n").expect("seed tasks");
        let output = run(&dir, &todo, args);
        assert_eq!(output.status.code(), Some(1), "{args:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("\"ok\":true"), "{stdout}");
        assert!(stdout.contains("second task"), "{stdout}");
        assert!(!stdout.contains("replacement"), "{stdout}");
        assert!(!stdout.contains("first task"), "{stdout}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("remaining tasks were not processed"),
            "{stderr}"
        );
        assert_eq!(
            std::fs::read_to_string(&todo).expect("read rewritten todo file"),
            "replacement\n"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn refresh_failure_preserves_json_and_returns_one() {
    let (dir, todo) = fixture("printf '\\377' > \"$TUXEDO_HOOKS_DONE_FILE\"");
    let output = run_add(&dir, &todo);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stdout).contains("\"ok\":true"));
    assert!(String::from_utf8_lossy(&output.stderr).contains("post-hook refresh for create"));
    assert!(
        std::fs::read_to_string(&todo)
            .expect("read committed todo file")
            .contains("hooked task")
    );
    let _ = std::fs::remove_dir_all(&dir);
}
