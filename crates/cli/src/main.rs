//! `storweave` CLI: `status` and `spike-mount`.

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use storweave_core::error::StorWeaveError;

mod bridge;
mod mount;
mod spike;
mod upload;

#[derive(Parser)]
#[command(
    name = "storweave",
    version,
    about = "Telegram + Google Drive as one virtual drive"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print index/schema status and whether the index file exists.
    Status {
        /// Path to the SQLite index.
        #[arg(long, default_value = "storweave.db")]
        db: PathBuf,
    },
    /// Mount a read-only FUSE tree for one backend (gdrive|telegram) at
    /// `--mountpoint`; bytes are read lazily per block through the cache.
    Mount {
        /// Backend to mount: `gdrive` or `telegram`.
        #[arg(long)]
        backend: String,
        /// Where to mount.
        #[arg(long)]
        mountpoint: PathBuf,
        /// Google Drive file id to expose.
        #[arg(long)]
        drive_id: Option<String>,
        /// Path to the OAuth client secret JSON.
        #[arg(long)]
        gdrive_secret: Option<PathBuf>,
        /// Path to a signed-in Telegram session file.
        #[arg(long)]
        tg_session: Option<PathBuf>,
        /// Telegram channel username.
        #[arg(long)]
        tg_channel: Option<String>,
        /// Telegram message id of the document to expose.
        #[arg(long)]
        tg_message: Option<i32>,
        /// Telegram api id (env `TG_API_ID`).
        #[arg(long, env = "TG_API_ID")]
        tg_api_id: Option<i32>,
        /// Telegram api hash (env `TG_API_HASH`).
        #[arg(long, env = "TG_API_HASH")]
        tg_api_hash: Option<String>,
        /// Inode LRU bound (default 50000).
        #[arg(long)]
        lru_inodes: Option<usize>,
        /// Read-cache directory (L2). Disabled when omitted.
        #[arg(long)]
        cache_dir: Option<PathBuf>,
        /// Read-cache budget in bytes (default 1 GiB).
        #[arg(long)]
        cache_bytes: Option<u64>,
        /// Accept local writes and queue them in the SQLite write-back queue.
        #[arg(long)]
        writable: bool,
        /// SQLite index holding the write-back queue (required with --writable).
        #[arg(long)]
        db: Option<PathBuf>,
    },
    /// Mount a read-only FUSE demo tree with one Drive file and one Telegram
    /// file: local paths (offline) or a live Drive file id.
    SpikeMount {
        /// Where to mount.
        #[arg(long)]
        mountpoint: PathBuf,
        /// A local file to expose as the Drive file (offline demo).
        #[arg(long)]
        drive_file: Option<PathBuf>,
        /// A local file to expose as the Telegram file (offline demo).
        #[arg(long)]
        telegram_file: Option<PathBuf>,
        /// Live Google Drive: file id to read the first 1 MiB of.
        #[arg(long)]
        drive_id: Option<String>,
        /// Live Google Drive: path to the user's OAuth client secret JSON.
        #[arg(long)]
        gdrive_secret: Option<PathBuf>,
        /// Live Telegram: path to a signed-in session file.
        #[arg(long)]
        tg_session: Option<PathBuf>,
        /// Live Telegram: channel username (e.g. `my_channel`).
        #[arg(long)]
        tg_channel: Option<String>,
        /// Live Telegram: message id of the document to read.
        #[arg(long)]
        tg_message: Option<i32>,
        /// Telegram api id (env `TG_API_ID`).
        #[arg(long, env = "TG_API_ID")]
        tg_api_id: Option<i32>,
        /// Telegram api hash (env `TG_API_HASH`).
        #[arg(long, env = "TG_API_HASH")]
        tg_api_hash: Option<String>,
    },
}

fn main() -> std::process::ExitCode {
    let cli = Cli::parse();
    let result = match cli.command {
        Command::Status { db } => cmd_status(&db),
        Command::Mount {
            backend,
            mountpoint,
            drive_id,
            gdrive_secret,
            tg_session,
            tg_channel,
            tg_message,
            tg_api_id,
            tg_api_hash,
            lru_inodes,
            cache_dir,
            cache_bytes,
            writable,
            db,
        } => {
            let options = mount::MountOptions {
                backend,
                mountpoint,
                drive_id,
                gdrive_secret,
                tg_session,
                tg_channel,
                tg_message,
                tg_api_id,
                tg_api_hash,
                lru_inodes,
                cache_dir,
                cache_bytes,
                writable,
                db,
            };
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| StorWeaveError::Transient(format!("runtime: {e}")))
                .and_then(|runtime| runtime.block_on(async { mount::run(options).await }))
        }
        Command::SpikeMount {
            mountpoint,
            drive_file,
            telegram_file,
            drive_id,
            gdrive_secret,
            tg_session,
            tg_channel,
            tg_message,
            tg_api_id,
            tg_api_hash,
        } => {
            let options = spike::Options {
                drive_file,
                telegram_file,
                drive_id,
                gdrive_secret,
                tg_session,
                tg_channel,
                tg_message,
                tg_api_id,
                tg_api_hash,
            };
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| StorWeaveError::Transient(format!("runtime: {e}")))
                .and_then(|runtime| {
                    runtime.block_on(async { spike::run(&mountpoint, options).await })
                })
        }
    };
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("storweave: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn cmd_status(db: &std::path::Path) -> Result<(), StorWeaveError> {
    let existed = db.exists();
    let index = storweave_index::Index::open(db, 2)
        .map_err(|e| StorWeaveError::Transient(format!("open index: {e}")))?;
    let version: i32 = index
        .reader()
        .call(|c| c.query_row("PRAGMA user_version", [], |row| row.get(0)))
        .map_err(|e| StorWeaveError::Transient(format!("schema version: {e}")))?;
    let files: i64 = index
        .reader()
        .call(|c| c.query_row("SELECT COUNT(*) FROM files", [], |row| row.get(0)))
        .map_err(|e| StorWeaveError::Transient(format!("count files: {e}")))?;
    println!(
        "db: {} ({})",
        db.display(),
        if existed { "existing" } else { "created" }
    );
    println!("schema_version: {version}");
    println!("files: {files}");
    println!("lru_inode_bound: {}", storweave_index::DEFAULT_LRU_INODES);
    Ok(())
}
