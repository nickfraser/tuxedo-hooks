//! Post-commit hook configuration and shell-free process execution.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// A task mutation that can trigger a configured post-commit hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookEvent {
    Create,
    Update,
    Complete,
    Archive,
    Delete,
    Uncomplete,
    Undo,
    Unarchive,
}

impl HookEvent {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Update => "update",
            Self::Complete => "complete",
            Self::Archive => "archive",
            Self::Delete => "delete",
            Self::Uncomplete => "uncomplete",
            Self::Undo => "undo",
            Self::Unarchive => "unarchive",
        }
    }
}

/// Optional executable path for every supported post-commit event.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct HookConfig {
    pub after_mutation: Option<PathBuf>,
}

/// Paths exported to the hook process. All values must be absolute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookContext {
    pub root: PathBuf,
    pub todo_file: PathBuf,
    pub done_file: PathBuf,
}

/// Outcome of executing a configured hook. Child output is deliberately not
/// retained or rendered: scripts cannot contaminate the TUI or CLI JSON stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookExecution {
    Succeeded,
    InvalidPath,
    SpawnFailed,
    Exited(i32),
    Signaled,
}

/// Result of rereading one file after a hook attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookRefresh {
    NotAttempted,
    Unchanged,
    Reloaded,
    ReadFailed(std::io::ErrorKind),
}

/// A presentation-free result queued by [`crate::core::Store`] after a hook
/// attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookReport {
    pub event: HookEvent,
    pub script: PathBuf,
    pub execution: HookExecution,
    pub live: HookRefresh,
    pub archive: HookRefresh,
}

impl HookReport {
    pub fn failed(&self) -> bool {
        self.execution != HookExecution::Succeeded
            || matches!(self.live, HookRefresh::ReadFailed(_))
            || matches!(self.archive, HookRefresh::ReadFailed(_))
    }

    /// Stable, child-output-free diagnostic for TUI flashes and CLI stderr.
    pub fn diagnostic(&self) -> String {
        let event = self.event.as_str();
        let script = self.script.display();
        let mut message = match self.execution {
            HookExecution::Succeeded => String::new(),
            HookExecution::InvalidPath => {
                format!("post-commit hook {event} failed: {script} is not an absolute path")
            }
            HookExecution::SpawnFailed => {
                format!("post-commit hook {event} failed: could not start {script}")
            }
            HookExecution::Exited(code) => {
                format!("post-commit hook {event} failed: {script} exited with status {code}")
            }
            HookExecution::Signaled => {
                format!("post-commit hook {event} failed: {script} terminated by signal")
            }
        };
        for (file, refresh) in [("live file", self.live), ("archive", self.archive)] {
            if let HookRefresh::ReadFailed(kind) = refresh {
                if !message.is_empty() {
                    message.push_str("; ");
                }
                message.push_str(&format!(
                    "post-hook refresh for {event} ({script}) could not read {file}: {kind}"
                ));
            }
        }
        message
    }
}

/// Execute one configured hook without invoking a shell or passing task data.
pub fn run(event: HookEvent, script: &Path, context: &HookContext) -> HookReport {
    let execution = if !script.is_absolute() {
        HookExecution::InvalidPath
    } else {
        match Command::new(script)
            .current_dir(&context.root)
            .env("TUXEDO_HOOKS_EVENT", event.as_str())
            .env("TUXEDO_HOOKS_ROOT", &context.root)
            .env("TUXEDO_HOOKS_TODO_FILE", &context.todo_file)
            .env("TUXEDO_HOOKS_DONE_FILE", &context.done_file)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
        {
            Ok(output) if output.status.success() => HookExecution::Succeeded,
            Ok(output) => match output.status.code() {
                Some(code) => HookExecution::Exited(code),
                None => HookExecution::Signaled,
            },
            Err(_) => HookExecution::SpawnFailed,
        }
    };
    HookReport {
        event,
        script: script.to_path_buf(),
        execution,
        live: HookRefresh::NotAttempted,
        archive: HookRefresh::NotAttempted,
    }
}

#[cfg(all(test, unix))]
pub(crate) fn write_test_hook(dir: &Path, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let path = dir.join("hook");
    std::fs::write(&path, format!("#!/bin/sh\nset -e\n{body}\n")).expect("write test hook");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
        .expect("make test hook executable");
    path
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_scripts_are_reported_without_execution() {
        let context = HookContext {
            root: PathBuf::from("/tmp"),
            todo_file: PathBuf::from("/tmp/todo.txt"),
            done_file: PathBuf::from("/tmp/done.txt"),
        };
        let report = run(HookEvent::Create, Path::new("hooks/lint"), &context);
        assert_eq!(report.execution, HookExecution::InvalidPath);
        assert!(report.failed());
        assert!(report.diagnostic().contains("not an absolute path"));
    }

    #[cfg(unix)]
    #[test]
    fn runner_sets_only_the_documented_context() {
        let dir = std::env::temp_dir().join(format!(
            "tuxedo-hooks-hook-test-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create test directory");
        let output = dir.join("context");
        let script = write_test_hook(
            &dir,
            "printf '%s\\n%s\\n%s\\n%s\\n%s\\n' \"$PWD\" \"$TUXEDO_HOOKS_EVENT\" \"$TUXEDO_HOOKS_ROOT\" \"$TUXEDO_HOOKS_TODO_FILE\" \"$TUXEDO_HOOKS_DONE_FILE\" > context",
        );
        let context = HookContext {
            root: dir.clone(),
            todo_file: dir.join("todo.txt"),
            done_file: dir.join("done.txt"),
        };

        let report = run(HookEvent::Archive, &script, &context);
        assert_eq!(report.execution, HookExecution::Succeeded);
        assert_eq!(
            std::fs::read_to_string(output).expect("read hook context"),
            format!(
                "{}\narchive\n{}\n{}\n{}\n",
                dir.display(),
                dir.display(),
                context.todo_file.display(),
                context.done_file.display(),
            )
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
