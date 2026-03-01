use std::path::PathBuf;

use anyhow::{Context, Result};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info};

use crate::model::PersistedRecord;

pub fn spawn_storage_writer(
    path: PathBuf,
    capacity: usize,
    mut shutdown_rx: watch::Receiver<bool>,
) -> mpsc::Sender<PersistedRecord> {
    let (tx, mut rx) = mpsc::channel(capacity);
    tokio::spawn(async move {
        if let Err(err) = run_writer(path.clone(), &mut rx, &mut shutdown_rx).await {
            error!(path = %path.display(), error = %err, "storage writer failed");
        } else {
            debug!(path = %path.display(), "storage writer stopped");
        }
    });
    tx
}

async fn run_writer(
    path: PathBuf,
    rx: &mut mpsc::Receiver<PersistedRecord>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("create storage directory {}", parent.display()))?;
    }
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .await
        .with_context(|| format!("open storage file {}", path.display()))?;
    let mut writer = BufWriter::new(file);
    info!(path = %path.display(), "storage writer started");

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            maybe_record = rx.recv() => {
                let Some(record) = maybe_record else {
                    break;
                };
                let mut line = serde_json::to_vec(&record)?;
                line.push(b'\n');
                writer.write_all(&line).await?;
            }
        }
    }

    while let Some(record) = rx.recv().await {
        let mut line = serde_json::to_vec(&record)?;
        line.push(b'\n');
        writer.write_all(&line).await?;
    }
    writer.flush().await?;
    Ok(())
}
