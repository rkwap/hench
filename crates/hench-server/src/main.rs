//! The `hench` command; see the `hench_server` library for what it does.

use std::io::{self, BufWriter, Write};
use std::process::ExitCode;

use clap::Parser;

#[tokio::main]
async fn main() -> ExitCode {
    let cli = hench_server::Cli::parse();
    hench_server::init_tracing(&cli);
    // Standard output alone writes line by line, and a listing has thousands of lines.
    let mut stdout = BufWriter::new(io::stdout());
    let mut result = hench_server::run(cli, &mut stdout).await;
    let flushed = stdout.flush();
    if result.is_ok() {
        result = flushed.map_err(anyhow::Error::from);
    }
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) if reader_left(&error) => ExitCode::SUCCESS,
        Err(error) => {
            // Errors name jobs, locks and schedules read from Redis. Not `eprintln!`, which
            // panics when standard error cannot be written.
            let message = format!("{error:#}");
            let message = hench_server::monitor::printable(&message);
            let _ = writeln!(io::stderr(), "hench: {message}");
            ExitCode::FAILURE
        }
    }
}

/// Whether the command stopped because the reader of its output did (`hench queues | head -1`),
/// which is no failure. Only the commands' own writes fail with a bare I/O or JSON error: one
/// of a Redis connection comes as a [`hench::Error`].
fn reader_left(error: &anyhow::Error) -> bool {
    let kind = match error.downcast_ref::<serde_json::Error>() {
        Some(error) => error.io_error_kind(),
        None => error.downcast_ref::<io::Error>().map(io::Error::kind),
    };
    kind == Some(io::ErrorKind::BrokenPipe)
}
