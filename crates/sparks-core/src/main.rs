use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use chrono::Utc;
use clap::Parser;
use sparks_core::asr::AsrClient;
use sparks_core::bootstrap::apply_bootstrap_profile;
use sparks_core::grpc::NodeControlService;
use sparks_core::orbit::{ExclusionPolygon, OrbitConfig, OrbitDetector, WebhookDispatcher};
use sparks_core::scheduler::{FleetState, FleetTiming, dispatch};
use sparks_core::state::{AppState, CoreConfig};
use sparks_core::storage::{BlobStore, PartitionMaintainer, RetentionPolicy, Storage};
use sparks_proto::BandPolicy;
use sqlx::postgres::PgPoolOptions;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "sparks-core",
    version,
    about = "Sparks core: fleet scheduler, full-take archive, MCP server"
)]
struct Args {
    #[arg(long, env = "SPARKS_HTTP_ADDR", default_value = "0.0.0.0:8080")]
    http_addr: SocketAddr,
    #[arg(long, env = "SPARKS_GRPC_ADDR", default_value = "0.0.0.0:50051")]
    grpc_addr: SocketAddr,
    #[arg(long, env = "DATABASE_URL")]
    database_url: String,
    #[arg(long, env = "SPARKS_BLOB_DIR", default_value = "./data/blobs")]
    blob_dir: PathBuf,
    #[arg(long, env = "SPARKS_WEB_DIR", default_value = "./web")]
    web_dir: PathBuf,
    #[arg(long, env = "SPARKS_MAP_DIR", default_value = "./data/maps")]
    map_dir: PathBuf,
    #[arg(
        long,
        env = "SPARKS_PUBLIC_URL",
        default_value = "http://localhost:8080"
    )]
    public_url: String,
    #[arg(long, env = "SPARKS_MCP_TOKEN", hide_env_values = true)]
    mcp_token: Option<String>,
    #[arg(long, env = "SPARKS_NODE_TOKEN", hide_env_values = true)]
    node_token: Option<String>,
    #[arg(long, env = "SPARKS_ASR_URL")]
    asr_url: Option<String>,
    #[arg(long, env = "SPARKS_WEBHOOK_TARGETS", hide_env_values = true)]
    webhook_targets: Option<String>,
    #[arg(long, env = "SPARKS_AIRPORT_EXCLUSIONS")]
    airport_exclusions: Option<String>,
    #[arg(long, env = "SPARKS_RETAIN_SPECTRUM_DAYS", default_value_t = 30)]
    retain_spectrum_days: u32,
    #[arg(long, env = "SPARKS_RETAIN_OBSERVATION_DAYS", default_value_t = 365)]
    retain_observation_days: u32,
    #[arg(
        long,
        env = "SPARKS_RETAIN_BLOB_DAYS",
        default_value_t = 30,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    retain_blob_days: u32,
    #[arg(long, env = "SPARKS_RETAIN_ADSB_DAYS", default_value_t = 14)]
    retain_adsb_days: u32,
    #[arg(long, env = "SPARKS_BOOTSTRAP_PROFILE", default_value = "none")]
    bootstrap_profile: String,
    #[arg(long, env = "SPARKS_HOP_DWELL_SECS", default_value_t = 5)]
    hop_dwell_secs: u64,
    /// Serve /mcp without a bearer token on a non-loopback address (trusted LAN/dev only).
    #[arg(
        long,
        env = "SPARKS_ALLOW_UNAUTHENTICATED_MCP",
        default_value_t = false
    )]
    allow_unauthenticated_mcp: bool,
    /// Serve gRPC NodeControl without a bearer token on a non-loopback address (trusted LAN/dev only).
    #[arg(
        long,
        env = "SPARKS_ALLOW_UNAUTHENTICATED_NODES",
        default_value_t = false
    )]
    allow_unauthenticated_nodes: bool,
    /// PEM certificate chain for native TLS on the gRPC NodeControl listener (requires --grpc-tls-key).
    #[arg(long, env = "SPARKS_GRPC_TLS_CERT")]
    grpc_tls_cert: Option<PathBuf>,
    /// PEM private key for native TLS on the gRPC NodeControl listener (requires --grpc-tls-cert).
    #[arg(long, env = "SPARKS_GRPC_TLS_KEY")]
    grpc_tls_key: Option<PathBuf>,
    /// Interval in seconds to check gRPC TLS certificate/key files for rotation.
    #[arg(
        long,
        env = "SPARKS_GRPC_TLS_RELOAD_SECS",
        default_value_t = 300,
        value_parser = clap::value_parser!(u64).range(5..)
    )]
    grpc_tls_reload_secs: u64,
    #[arg(long, env = "SPARKS_ASR_WORKERS", default_value_t = 2)]
    asr_workers: usize,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();
    if sparks_core::mcp::check_mcp_exposure(
        args.http_addr,
        args.mcp_token.as_deref(),
        args.allow_unauthenticated_mcp,
    )? {
        tracing::warn!(
            http_addr = %args.http_addr,
            "MCP is served WITHOUT authentication on a non-loopback address (--allow-unauthenticated-mcp)"
        );
    }
    if sparks_core::grpc::check_node_exposure(
        args.grpc_addr,
        args.node_token.as_deref(),
        args.allow_unauthenticated_nodes,
    )? {
        tracing::warn!(
            grpc_addr = %args.grpc_addr,
            "gRPC NodeControl is served WITHOUT authentication on a non-loopback address (--allow-unauthenticated-nodes)"
        );
    }
    let grpc_tls = sparks_core::grpc_tls::parse_tls_args(
        args.grpc_tls_cert,
        args.grpc_tls_key,
        args.grpc_tls_reload_secs,
    )?;

    let pool = PgPoolOptions::new()
        .max_connections(16)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&args.database_url)
        .await
        .context("connecting to PostgreSQL")?;
    tokio::fs::create_dir_all(&args.blob_dir)
        .await
        .context("creating blob dir")?;
    let retention = RetentionPolicy {
        spectrum_days: args.retain_spectrum_days,
        observation_days: args.retain_observation_days,
        blob_days: args.retain_blob_days,
        adsb_days: args.retain_adsb_days,
    };
    let storage = Storage::new(pool, BlobStore::new(&args.blob_dir)).with_retention(retention);
    storage.migrate().await.context("running migrations")?;

    let closed = storage
        .close_open_receiver_intervals(Utc::now(), "core_restart")
        .await
        .context("closing receiver intervals left open by the previous run")?;
    tracing::info!(closed, "receiver intervals closed for restart");

    let maintainer = PartitionMaintainer::new(&storage, retention);
    let report = maintainer
        .run_once(Utc::now())
        .await
        .context("initial partition maintenance")?;
    tracing::info!(
        created = report.created.len(),
        detached = report.detached.len(),
        blobs_pruned = report.blobs_pruned,
        sightings_closed = report.sightings.closed,
        sightings_pruned = report.sightings.pruned,
        intervals_pruned = report.intervals_pruned,
        "partitions ready"
    );
    maintainer.spawn(Duration::from_secs(3_600));

    let webhooks = WebhookDispatcher::from_json(args.webhook_targets.as_deref())?;
    let exclusions: Vec<ExclusionPolygon> = match args
        .airport_exclusions
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        Some(raw) => serde_json::from_str(raw).context("parsing SPARKS_AIRPORT_EXCLUSIONS")?,
        None => Vec::new(),
    };
    let timing = FleetTiming {
        hop_dwell: Duration::from_secs(args.hop_dwell_secs.clamp(2, 300)),
        ..FleetTiming::default()
    };
    let state = AppState::new(
        storage,
        Arc::new(FleetState::with_timing(
            BandPolicy::default_rx_only(),
            timing,
        )),
        OrbitDetector::new(OrbitConfig {
            exclusions,
            ..OrbitConfig::default()
        }),
        webhooks,
        AsrClient::new(args.asr_url.clone()),
        CoreConfig {
            public_url: args.public_url.clone(),
            mcp_token: args.mcp_token.clone().filter(|s| !s.trim().is_empty()),
            node_token: args.node_token.clone().filter(|s| !s.trim().is_empty()),
            web_dir: args.web_dir.clone(),
            map_dir: args.map_dir.clone(),
        },
    );
    if state.asr.enabled() {
        let workers = sparks_core::ingest::spawn_asr_workers(&state, args.asr_workers.clamp(1, 8));
        let requeued = sparks_core::ingest::backfill_pending_asr(&state).await;
        sparks_core::ingest::spawn_asr_backfill(&state, Duration::from_secs(300));
        tracing::info!(workers = workers.len(), requeued, "asr worker pool started");
    }
    let restored = state.restore_watches().await?;
    let merit_cells = sparks_core::storage_merit::restore_fleet_merit(&state.storage, &state.fleet)
        .await
        .context("loading receiver merit")?;
    let emissions = state
        .storage
        .load_emissions(2048)
        .await
        .context("loading emissions")?;
    let restored_emissions = emissions.len();
    state.fleet.restore_emissions(emissions);
    state.fleet.restore_power_offsets(
        state
            .storage
            .load_power_offsets()
            .await
            .context("loading power offsets")?,
    );
    let merit_persister = sparks_core::storage_merit::spawn_merit_persister(
        state.storage.clone(),
        state.fleet.clone(),
        Duration::from_secs(60),
        state.shutdown_rx(),
    );
    state
        .reload_birdie_masks()
        .await
        .context("loading birdie masks")?;
    let seeded = apply_bootstrap_profile(&state, &args.bootstrap_profile).await?;
    tracing::info!(
        restored,
        merit_cells,
        restored_emissions,
        seeded_profiles = seeded.profiles_seeded,
        seeded_triggers = seeded.triggers_seeded,
        seeded_watches = seeded.watches_seeded,
        hop_dwell_secs = args.hop_dwell_secs,
        webhook_targets = ?state.webhooks.target_ids(),
        asr = state.asr.enabled(),
        mcp_auth = state.config.mcp_token.is_some(),
        node_auth = state.config.node_token.as_deref().is_some_and(|s| !s.trim().is_empty()),
        grpc_tls = grpc_tls.is_some(),
        retain_blob_days = args.retain_blob_days,
        "sparks-core state ready"
    );

    state.spawn_interval_reconciler(sparks_core::state::INTERVAL_RECONCILE_PERIOD);

    let ticker = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        let mut ticks: u64 = 0;
        loop {
            interval.tick().await;
            ticks += 1;
            let outbound = ticker.fleet.hop_tick(std::time::Instant::now());
            let moved = !outbound.is_empty();
            dispatch(outbound).await;
            if moved {
                ticker.notify_fleet_changed("hop_tick");
            }
            if ticks.is_multiple_of(60) {
                ticker.orbit().prune(Utc::now());
            }
        }
    });

    let grpc = NodeControlService::new(state.clone()).into_server();
    let grpc_addr = args.grpc_addr;
    let shutdown_state = state.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        shutdown_state.signal_shutdown();
    });
    let mut grpc_shutdown = state.shutdown_rx();
    let grpc_tls_enabled = grpc_tls.is_some();
    let grpc_task = if let Some(tls_cfg) = grpc_tls {
        let (_, incoming) =
            sparks_core::grpc_tls::bind_tls_incoming(grpc_addr, tls_cfg, state.shutdown_rx())
                .await
                .context("starting gRPC TLS listener")?;
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .http2_keepalive_interval(Some(Duration::from_secs(20)))
                .http2_keepalive_timeout(Some(Duration::from_secs(10)))
                .add_service(grpc)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = grpc_shutdown.wait_for(|&stopped| stopped).await;
                })
                .await
        })
    } else {
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .http2_keepalive_interval(Some(Duration::from_secs(20)))
                .http2_keepalive_timeout(Some(Duration::from_secs(10)))
                .tcp_keepalive(Some(Duration::from_secs(30)))
                .add_service(grpc)
                .serve_with_shutdown(grpc_addr, async move {
                    let _ = grpc_shutdown.wait_for(|&stopped| stopped).await;
                })
                .await
        })
    };
    tracing::info!(%grpc_addr, tls = grpc_tls_enabled, "gRPC NodeControl listening");

    let listener = tokio::net::TcpListener::bind(args.http_addr)
        .await
        .context("binding HTTP")?;
    tracing::info!(http_addr = %args.http_addr, public_url = %args.public_url, "HTTP API, dashboard and MCP listening");
    let mut http_shutdown = state.shutdown_rx();
    axum::serve(listener, sparks_core::http_api::router(state.clone()))
        .with_graceful_shutdown(async move {
            let _ = http_shutdown.wait_for(|&stopped| stopped).await;
        })
        .await?;
    grpc_task.await??;
    if let Err(err) = merit_persister.await {
        tracing::warn!(error = %err, "receiver merit persister failed");
    }
    if let Err(err) =
        sparks_core::storage_merit::persist_fleet_merit(&state.storage, &state.fleet).await
    {
        tracing::warn!(error = %err, "final receiver merit save failed");
    }
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
}
