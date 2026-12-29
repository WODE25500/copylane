use std::io::{IsTerminal, stdout};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use copylane_core::{
    CancellationSignal, ConflictPolicy, TransferEvent, TransferJob, TransferOptions,
    TransferReport, TransferStatus,
};

#[derive(Debug, Parser)]
#[command(
    name = "copylane",
    version,
    about = "Resumable, verifiable file copy tool"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Copy one or more files or directories into a destination directory.
    Copy {
        #[arg(required = true)]
        sources: Vec<PathBuf>,

        /// Destination directory; each completed source keeps its top-level name.
        #[arg(long = "to")]
        destination: PathBuf,

        #[arg(long, value_enum, default_value_t = ConflictArgument::Fail)]
        conflict: ConflictArgument,

        /// Verify each completed source and target pair with BLAKE3.
        #[arg(long)]
        verify: bool,

        /// I/O buffer size in MiB.
        #[arg(long, default_value_t = 4)]
        buffer_mib: usize,

        /// Print machine-readable results without interactive progress.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum ConflictArgument {
    Fail,
    Skip,
    Overwrite,
    Rename,
}

impl From<ConflictArgument> for ConflictPolicy {
    fn from(value: ConflictArgument) -> Self {
        match value {
            ConflictArgument::Fail => Self::Fail,
            ConflictArgument::Skip => Self::Skip,
            ConflictArgument::Overwrite => Self::Overwrite,
            ConflictArgument::Rename => Self::Rename,
        }
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Copy {
            sources,
            destination,
            conflict,
            verify,
            buffer_mib,
            json,
        } => {
            let buffer_size = buffer_mib
                .checked_mul(1024 * 1024)
                .context("buffer size is too large")?;
            let options = TransferOptions {
                destination,
                conflict_policy: conflict.into(),
                verify,
                buffer_size,
            };
            let mut job = TransferJob::prepare(&sources, options)?;
            let summary = job.summary();

            let cancellation = CancellationSignal::new();
            install_signal_handler(cancellation.clone())?;
            let mut printer = (!json).then(|| TextProgress::new(stdout().is_terminal()));

            if let Some(printer) = &mut printer {
                printer.print_summary(&summary);
            }

            let report = job.run(&cancellation, |event| {
                if let Some(printer) = &mut printer {
                    printer.handle(event);
                }
            })?;
            if let Some(printer) = &mut printer {
                printer.finish();
            }

            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                print_report(&report);
            }
            if report.status == TransferStatus::Cancelled {
                std::process::exit(130);
            }
            Ok(())
        }
    }
}

fn install_signal_handler(cancellation: CancellationSignal) -> Result<()> {
    let count = Arc::new(AtomicUsize::new(0));
    ctrlc::set_handler(move || {
        let current = count.fetch_add(1, Ordering::SeqCst) + 1;
        if current == 1 {
            eprintln!(
                "\nInterrupt received; saving progress safely. Press Ctrl+C again to exit immediately."
            );
            cancellation.cancel();
        } else {
            eprintln!(
                "\nForce exit requested. Transfer metadata and partial files are preserved for resume."
            );
            std::process::exit(130);
        }
    })
    .context("cannot install Ctrl+C handler")
}

struct TextProgress {
    interactive: bool,
    last_update: Instant,
    line_open: bool,
}

impl TextProgress {
    fn new(interactive: bool) -> Self {
        Self {
            interactive,
            last_update: Instant::now(),
            line_open: false,
        }
    }

    fn print_summary(&self, summary: &copylane_core::JobSummary) {
        let mode = if summary.is_resumed { "resume" } else { "new" };
        println!(
            "Job {mode}: {} | {} files | {}",
            short_job_id(&summary.job_id),
            summary.total_files,
            human_size(summary.total_bytes)
        );
        println!("Destination: {}", summary.destination.display());
    }

    fn handle(&mut self, event: TransferEvent) {
        match event {
            TransferEvent::JobStarted { .. } => {}
            TransferEvent::FileStarted {
                source,
                target,
                size_bytes,
                resume_from,
                ..
            } => {
                self.finish();
                if resume_from > 0 {
                    println!(
                        "Resume: {} -> {} | resuming at {} / {}",
                        source.display(),
                        target.display(),
                        human_size(resume_from),
                        human_size(size_bytes)
                    );
                } else {
                    println!(
                        "Copy: {} -> {} | {}",
                        source.display(),
                        target.display(),
                        human_size(size_bytes)
                    );
                }
            }
            TransferEvent::BytesCopied {
                copied_bytes,
                size_bytes,
                ..
            } => {
                if !self.interactive || self.last_update.elapsed().as_millis() < 250 {
                    return;
                }
                self.last_update = Instant::now();
                let ratio = if size_bytes == 0 {
                    100.0
                } else {
                    copied_bytes as f64 / size_bytes as f64 * 100.0
                };
                print!(
                    "\r  {} / {} ({ratio:.1}%)",
                    human_size(copied_bytes),
                    human_size(size_bytes)
                );
                let _ = std::io::Write::flush(&mut std::io::stdout());
                self.line_open = true;
            }
            TransferEvent::FileFinished {
                target,
                copied_bytes,
                resumed_bytes,
                verified,
                ..
            } => {
                self.finish();
                let verification = if verified { " | BLAKE3 verified" } else { "" };
                let resumed = if resumed_bytes > 0 {
                    format!(" | resumed {}", human_size(resumed_bytes))
                } else {
                    String::new()
                };
                println!(
                    "Finished: {} | wrote {}{}{}",
                    target.display(),
                    human_size(copied_bytes),
                    resumed,
                    verification
                );
            }
            TransferEvent::FileSkipped { target, reason, .. } => {
                self.finish();
                println!("Skipped: {} | {reason}", target.display());
            }
        }
    }

    fn finish(&mut self) {
        if self.line_open {
            println!();
            self.line_open = false;
        }
    }
}

fn print_report(report: &TransferReport) {
    let status = match report.status {
        TransferStatus::Completed => "completed",
        TransferStatus::Cancelled => "cancelled; rerun the same command to resume",
    };
    println!(
        "Transfer {status} | copied {} files | skipped {} | wrote {} | resumed {} | verified {} | {} ms",
        report.copied_files,
        report.skipped_files,
        human_size(report.copied_bytes),
        human_size(report.resumed_bytes),
        report.verified_files,
        report.elapsed_ms
    );
}

fn short_job_id(job_id: &str) -> &str {
    job_id.get(..12).unwrap_or(job_id)
}

fn human_size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} {}", UNITS[unit])
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}
