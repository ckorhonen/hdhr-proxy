use std::process::Stdio;

use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::config::StreamFilterConfig;

/// Spawns an optional external stdin->stdout filter process (e.g., audio-only remux).
pub fn spawn_stream_filter(
    cfg: &StreamFilterConfig,
) -> std::io::Result<(ChildStdin, ChildStdout, Child)> {
    let mut cmd = Command::new(&cfg.program);
    cmd.args(&cfg.args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = cmd.spawn()?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| std::io::Error::other("failed to open filter stdin"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| std::io::Error::other("failed to open filter stdout"))?;
    Ok((stdin, stdout, child))
}
