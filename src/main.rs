mod cli;
mod config;
mod engine;
mod feature_calc;
mod model;
mod order_book;
mod publish;
mod source;
mod storage;
mod tui;

use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use cli::Cli;
use config::RuntimeConfig;
use engine::{spawn_router, spawn_symbol_engines};
use publish::grpc::GrpcRemotePublisher;
use publish::{MetadataHub, RemotePublisher};
use tokio::sync::{broadcast, mpsc, watch};
use tracing::{error, info, warn};

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let config = RuntimeConfig::from_cli(&cli)?;
    init_tracing(config.tui.enabled);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (feature_tx, _) = broadcast::channel(config.runtime.feature_broadcast_capacity);
    let symbols = config.symbols();
    let (tui_book_tx, tui_book_rx) = if config.tui.enabled {
        let (tx, rx) = broadcast::channel(config.tui.broadcast_capacity);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    let (event_tx, event_rx) = mpsc::channel(config.runtime.event_channel_capacity);

    let storage_tx = if let Some(path) = config.storage.path.clone() {
        Some(storage::spawn_storage_writer(
            path,
            config.storage.channel_capacity,
            shutdown_rx.clone(),
        ))
    } else {
        None
    };
    let metadata_hub = config
        .remote
        .enabled
        .then(|| Arc::new(MetadataHub::new(config.runtime.feature_broadcast_capacity)));
    let remote_feature_tx = config.remote.enabled.then(|| {
        let (tx, _) = broadcast::channel(config.runtime.feature_broadcast_capacity);
        tx
    });

    let mut source = source::build_source(&config)?;
    source.init().await.context("source init failed")?;
    let (symbol_txs, mut symbol_handles) = spawn_symbol_engines(
        &config,
        feature_tx.clone(),
        remote_feature_tx.clone(),
        tui_book_tx.clone(),
        config.tui.depth_levels,
        shutdown_rx.clone(),
    )?;
    let router_handle = spawn_router(
        event_rx,
        symbol_txs,
        storage_tx.clone(),
        metadata_hub.clone(),
        shutdown_rx.clone(),
    );

    let source_handle = tokio::spawn(source.run(event_tx, shutdown_rx.clone()));

    let remote_handle = if config.remote.enabled {
        let publisher: Arc<dyn RemotePublisher> = Arc::new(
            GrpcRemotePublisher::new(
                config.remote.grpc_bind,
                remote_feature_tx
                    .clone()
                    .expect("remote feature tx should exist when remote is enabled"),
                metadata_hub
                    .clone()
                    .expect("metadata hub should exist when remote is enabled"),
            )
            .context("invalid --grpc-bind address")?,
        );
        Some(tokio::spawn(publisher.run(shutdown_rx.clone())))
    } else {
        None
    };

    let tui_handle = if config.tui.enabled {
        match tui_book_rx {
            Some(book_rx) => Some(tokio::spawn(tui::run_tui(
                symbols.clone(),
                config.tui.depth_levels,
                config.feature.publish_hz,
                feature_tx.subscribe(),
                book_rx,
                shutdown_rx.clone(),
                shutdown_tx.clone(),
            ))),
            None => {
                warn!("tui enabled without book stream receiver");
                None
            }
        }
    } else {
        None
    };

    info!(
        exchange = %config.exchange(),
        symbols = ?symbols,
        "exchange-feed started"
    );

    let mut shutdown_wait_rx = shutdown_rx.clone();
    tokio::select! {
        value = tokio::signal::ctrl_c() => {
            value.context("failed waiting for ctrl-c")?;
            info!("shutdown signal received");
        }
        value = shutdown_wait_rx.changed() => {
            if value.is_ok() && *shutdown_wait_rx.borrow() {
                info!("shutdown requested by task");
            }
        }
    }
    let _ = shutdown_tx.send(true);

    if let Err(err) = source_handle.await {
        error!(error = %err, "source task join failed");
    }
    if let Err(err) = router_handle.await {
        error!(error = %err, "router task join failed");
    }
    while let Some(handle) = symbol_handles.pop() {
        if let Err(err) = handle.await {
            error!(error = %err, "symbol engine task join failed");
        }
    }
    if let Some(handle) = remote_handle {
        if let Err(err) = handle.await {
            error!(error = %err, "grpc publisher task join failed");
        }
    }
    if let Some(handle) = tui_handle {
        if let Err(err) = handle.await {
            error!(error = %err, "tui task join failed");
        }
    }

    Ok(())
}

fn init_tracing(enable_tui: bool) {
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "exchange_feed=info,tower=warn".into());

    if enable_tui {
        // When running a TUI, writing logs to the terminal will corrupt the screen.
        // Send them to a file instead.
        let log_path = std::path::PathBuf::from("exchange-feed.log");
        let make_writer = move || {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_path)
                .unwrap_or_else(|err| panic!("open log file {}: {err}", log_path.display()));
            std::io::BufWriter::new(file)
        };
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_target(false)
            .with_ansi(false)
            .compact()
            .with_writer(make_writer)
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_target(false)
            .compact()
            .init();
    }
}
