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
#[command(name = "copylane", version, about = "可恢复、可校验的文件复制工具")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// 复制一个或多个文件/目录到目标目录。
    Copy {
        #[arg(required = true)]
        sources: Vec<PathBuf>,

        /// 目标目录；复制成功后会在其中保留源名称。
        #[arg(long = "to")]
        destination: PathBuf,

        #[arg(long, value_enum, default_value_t = ConflictArgument::Fail)]
        conflict: ConflictArgument,

        /// 复制完成后用 BLAKE3 校验源与目标。
        #[arg(long)]
        verify: bool,

        /// 单个 I/O 缓冲区大小，单位 MiB。
        #[arg(long, default_value_t = 4)]
        buffer_mib: usize,

        /// 输出机器可读结果，不显示交互进度。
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
            eprintln!("\n收到中断信号，正在安全保存进度；再次按 Ctrl+C 将立即退出。");
            cancellation.cancel();
        } else {
            eprintln!("\n强制退出：任务清单和临时文件已保留，可重新运行恢复。");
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
        let mode = if summary.is_resumed {
            "恢复"
        } else {
            "新建"
        };
        println!(
            "任务 {mode}: {} | {} 个文件 | {}",
            short_job_id(&summary.job_id),
            summary.total_files,
            human_size(summary.total_bytes)
        );
        println!("目标: {}", summary.destination.display());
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
                        "继续: {} -> {} | 从 {} / {} 恢复",
                        source.display(),
                        target.display(),
                        human_size(resume_from),
                        human_size(size_bytes)
                    );
                } else {
                    println!(
                        "复制: {} -> {} | {}",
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
                let verification = if verified { " | BLAKE3 已校验" } else { "" };
                let resumed = if resumed_bytes > 0 {
                    format!(" | 恢复 {}", human_size(resumed_bytes))
                } else {
                    String::new()
                };
                println!(
                    "完成: {} | 本次写入 {}{}{}",
                    target.display(),
                    human_size(copied_bytes),
                    resumed,
                    verification
                );
            }
            TransferEvent::FileSkipped { target, reason, .. } => {
                self.finish();
                println!("跳过: {} | {reason}", target.display());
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
        TransferStatus::Completed => "完成",
        TransferStatus::Cancelled => "已中断，可重新运行相同命令恢复",
    };
    println!(
        "任务{status} | 复制 {} 个文件 | 跳过 {} 个 | 本次写入 {} | 恢复 {} | 校验 {} 个 | {} ms",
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
