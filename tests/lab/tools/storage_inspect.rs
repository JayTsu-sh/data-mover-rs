use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::Parser;
use data_mover::model::{EntryKind, StoragePath};
use data_mover::storage::{
    BackendConnectError, ReadRequest, SourceDescriptor, Storage, StorageRoleFailure,
};
use futures::StreamExt as _;
use tokio_util::sync::CancellationToken;

use endpoint_support::Result;

#[allow(dead_code)]
#[path = "../../../examples/support/endpoint.rs"]
mod endpoint_support;

#[derive(Debug, Parser)]
#[command(about = "Reopen one stored file and print its exact size and BLAKE3 hash")]
struct Args {
    #[arg(long)]
    storage: String,

    #[arg(long)]
    path: String,

    /// Signal that metadata resolution is complete before starting the data read.
    #[arg(long, requires = "go_file")]
    ready_file: Option<PathBuf>,

    /// Wait for this file before starting the data read.
    #[arg(long, requires = "ready_file")]
    go_file: Option<PathBuf>,

    /// Nightly fault-injection aid: delay consumption of each bounded read chunk.
    #[arg(long, default_value_t = 0)]
    chunk_delay_ms: u64,

    /// Cancel the live read after the fault proxy has confirmed a stalled connection.
    #[arg(long, conflicts_with = "print_mode")]
    cancel_file: Option<PathBuf>,

    /// Print only the applicable permission bits instead of reading file data.
    #[arg(long)]
    print_mode: bool,
}

async fn compute_hash(
    storage: &Storage,
    entry: &SourceDescriptor,
    delay_ms: u64,
    cancel: CancellationToken,
) -> Result<String> {
    let size = entry.size.ok_or("inspection size is unknown")?;
    let source = storage.read_source()?;
    let mut stream = source
        .read(ReadRequest {
            path: entry.path.clone(),
            range: Some(0..size),
            expected_source: Some(entry.source_identity.clone()),
            maximum_chunk_bytes: 2 * 1024 * 1024,
            read_inflight: 4,
            read_budget: None,
            cancel,
            source_qos: None,
            version: entry.version().clone(),
        })
        .await?;
    let mut read = 0_u64;
    let mut hash = blake3::Hasher::new();
    while let Some(chunk) = stream.next().await {
        let bytes = chunk?;
        read = read
            .checked_add(u64::try_from(bytes.len())?)
            .ok_or("inspection length overflow")?;
        hash.update(&bytes);
        if delay_ms != 0 {
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        }
    }
    if read != size {
        return Err(format!("inspection read length mismatch: expected {size}, got {read}").into());
    }
    Ok(hash.finalize().to_hex().to_string())
}

async fn wait_for_go(ready_file: Option<&Path>, go_file: Option<&Path>) -> Result<()> {
    let (Some(ready_file), Some(go_file)) = (ready_file, go_file) else {
        return Ok(());
    };
    tokio::fs::write(ready_file, b"ready\n").await?;
    for _ in 0..3_000 {
        if tokio::fs::try_exists(go_file).await? {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    Err("inspection start barrier timed out".into())
}

#[tokio::main]
async fn main() -> Result<()> {
    let result = inspect(Args::parse()).await;
    if let Err(error) = &result {
        if let Some(role) = error.downcast_ref::<StorageRoleFailure>() {
            match role {
                StorageRoleFailure::Entry(e) => eprintln!(
                    "FAULT Entry {:?} {:?} {:?}",
                    e.operation(),
                    e.class(),
                    e.transience()
                ),
                StorageRoleFailure::Session(e) => eprintln!(
                    "FAULT Session {:?} {:?} {:?}",
                    e.operation(),
                    e.class(),
                    e.transience()
                ),
            }
        } else if let Some(e) = error
            .downcast_ref::<BackendConnectError>()
            .and_then(BackendConnectError::session_failure)
        {
            eprintln!(
                "FAULT Session {:?} {:?} {:?}",
                e.operation(),
                e.class(),
                e.transience()
            );
        }
    }
    result
}

async fn inspect(args: Args) -> Result<()> {
    let storage = endpoint_support::connect(&args.storage).await?;
    let path = StoragePath::new(args.path.clone())?;
    let entry = storage.read_source()?.describe(&path).await?;
    if entry.kind != EntryKind::File {
        return Err("inspection target is not a regular file".into());
    }
    if args.print_mode {
        let facts = storage.metadata()?.permissions(&entry).await?;
        println!(
            "{:o}",
            facts
                .mode
                .ok_or("inspection target has no permission mode")?
                & 0o7777
        );
        return Ok(());
    }
    let size = entry.size.ok_or("inspection size is unknown")?;
    wait_for_go(args.ready_file.as_deref(), args.go_file.as_deref()).await?;
    let cancel = CancellationToken::new();
    let read = compute_hash(&storage, &entry, args.chunk_delay_ms, cancel.clone());
    tokio::pin!(read);
    if let Some(trigger) = args.cancel_file {
        tokio::select! {
            result = &mut read => {
                result?;
                return Err("read finished before cancellation".into());
            }
            result = async {
                while !tokio::fs::try_exists(&trigger).await? {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok::<_, std::io::Error>(())
            } => result?,
        }
        return cancel_read(&cancel, read, Duration::from_secs(2)).await;
    }
    let hash = read.await?;
    println!("{size}\t{hash}");
    Ok(())
}

async fn cancel_read(
    cancel: &CancellationToken,
    read: impl std::future::Future<Output = Result<String>>,
    limit: Duration,
) -> Result<()> {
    let start = Instant::now();
    cancel.cancel();
    // A poll can run past the timer and still return Ready. Check wall time
    // before propagating the typed cancellation to the gate.
    let result = tokio::time::timeout(limit, read).await;
    let elapsed = start.elapsed();
    eprintln!("cancel_elapsed_ms={}", elapsed.as_millis());
    if elapsed > limit {
        return Err("read exceeded cancellation deadline".into());
    }
    result??;
    Err("cancelled read unexpectedly succeeded".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn timely_read_error_keeps_its_original_type() {
        let cancel = CancellationToken::new();
        let read = async {
            cancel.cancelled().await;
            Err(std::io::Error::other("read cancelled").into())
        };
        let error = cancel_read(&cancel, read, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(error.is::<std::io::Error>());
    }

    #[tokio::test]
    async fn late_ready_result_cannot_certify_cancellation() {
        let cancel = CancellationToken::new();
        let read = async {
            assert!(cancel.is_cancelled());
            std::thread::sleep(Duration::from_millis(20));
            Err("late cancellation".into())
        };
        let error = cancel_read(&cancel, read, Duration::from_millis(5))
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "read exceeded cancellation deadline");
    }
}
