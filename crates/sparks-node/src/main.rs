mod aprs;
mod bench;
mod capture;
mod config;
mod control;
mod decoders;
mod device;
mod hardware;
mod link;
mod live;
mod replay;
mod rtlsdr;
mod spool;
mod stub;
mod survey;
mod tap;
mod uplink;
mod util;
mod virtual_node;
mod weak_signal;

use std::path::PathBuf;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};
use tracing_subscriber::EnvFilter;

use crate::config::{DEFAULT_SITE_LAT, DEFAULT_SITE_LON, ReceiverConfig};
use crate::control::Driver;
use crate::hardware::{HardwareNode, HardwareOptions};
use crate::link::LinkConfig;
use crate::uplink::Uplink;
use crate::virtual_node::VirtualNode;

const DEFAULT_GAIN_DB: f32 = 29.7;

#[derive(Parser)]
#[command(name = "sparks-node", version, about = "SPARKS edge node")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Measure the attached RTL-SDR: throughput, retune settling, and the full DSP chain.
    Bench {
        #[arg(long)]
        serial: Option<String>,
        #[arg(long, default_value_t = DEFAULT_GAIN_DB)]
        gain_db: f32,
        #[arg(long)]
        out_dir: Option<PathBuf>,
    },
    /// Dial Core and serve receivers over gRPC.
    Run {
        #[arg(long, value_enum)]
        mode: Mode,
        #[arg(long, default_value = "node-phx-01", env = "SPARKS_NODE_ID")]
        node_id: String,
        #[arg(long, default_value = "PHX", env = "SPARKS_SITE_TAG")]
        site_tag: String,
        #[arg(
            long,
            default_value = "http://127.0.0.1:50051",
            env = "SPARKS_CORE_URL"
        )]
        core_url: String,
        /// Optional bearer token for authenticating against remote sparks-core gRPC.
        #[arg(long, env = "SPARKS_NODE_TOKEN", hide_env_values = true)]
        node_token: Option<String>,
        #[arg(long, default_value_t = DEFAULT_GAIN_DB)]
        gain_db: f32,
        /// Restrict the hardware pool to the dongle with this EEPROM serial.
        #[arg(long)]
        serial: Option<String>,
        /// Virtual stub receivers added to the hardware pool (`{site}-sim-NN`).
        #[arg(long, default_value_t = 0, env = "SPARKS_VIRTUAL_STUBS")]
        virtual_stubs: usize,
        /// Skip probing physical USB RTL-SDRs (useful for stub-only remote simulation nodes).
        #[arg(long, default_value_t = false, env = "SPARKS_NO_HARDWARE")]
        no_hardware: bool,
        /// Per-dongle metadata overrides: a JSON file path or inline JSON.
        #[arg(long, env = "SPARKS_RECEIVER_CONFIG")]
        receiver_config: Option<String>,
        #[command(flatten)]
        site: SiteArgs,
    },
    /// Replay a captured `.cu8` corpus through the live DSP/decoder pipeline into Core.
    ReplayCorpus {
        #[arg(long)]
        manifest: PathBuf,
        #[arg(
            long,
            default_value = "http://127.0.0.1:50051",
            env = "SPARKS_CORE_URL"
        )]
        core_url: String,
        /// Optional bearer token for authenticating against remote sparks-core gRPC.
        #[arg(long, env = "SPARKS_NODE_TOKEN", hide_env_values = true)]
        node_token: Option<String>,
        #[arg(long, default_value = "PHX", env = "SPARKS_SITE_TAG")]
        site_tag: String,
        #[arg(long, default_value = "node-phx-replay")]
        node_id: String,
        /// Receiver id stamped on replayed telemetry; defaults to `{site}-corpus-01`.
        #[arg(long)]
        receiver_id: Option<String>,
        #[command(flatten)]
        site: SiteArgs,
    },
}

#[derive(clap::Args, Clone, Copy)]
struct SiteArgs {
    #[arg(long, default_value_t = DEFAULT_SITE_LAT, env = "SPARKS_SITE_LAT", allow_hyphen_values = true)]
    lat: f64,
    #[arg(long, default_value_t = DEFAULT_SITE_LON, env = "SPARKS_SITE_LON", allow_hyphen_values = true)]
    lon: f64,
}

#[derive(Clone, Copy, ValueEnum)]
enum Mode {
    Virtual,
    Hardware,
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    match Cli::parse().command {
        Command::Bench {
            serial,
            gain_db,
            out_dir,
        } => bench::run(&bench::BenchOptions {
            serial,
            gain_db,
            out_dir,
        }),
        Command::Run {
            mode,
            node_id,
            site_tag,
            core_url,
            node_token,
            gain_db,
            serial,
            virtual_stubs,
            no_hardware,
            receiver_config,
            site,
        } => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            let config = LinkConfig {
                core_url,
                node_token,
            };
            match mode {
                Mode::Virtual => {
                    let node = VirtualNode::new(&node_id, &site_tag);
                    runtime.block_on(serve(node, config))
                }
                Mode::Hardware => {
                    let node = HardwareNode::open(&HardwareOptions {
                        node_id,
                        site_tag,
                        serial,
                        gain_db,
                        virtual_stubs,
                        no_hardware,
                        receiver_config: ReceiverConfig::load(receiver_config.as_deref())?,
                        lat: site.lat,
                        lon: site.lon,
                    })?;
                    runtime.block_on(serve(node, config))
                }
            }
        }
        Command::ReplayCorpus {
            manifest,
            core_url,
            node_token,
            site_tag,
            node_id,
            receiver_id,
            site,
        } => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            runtime.block_on(replay::run(replay::ReplayOptions {
                manifest,
                core_url,
                node_token,
                node_id,
                site_tag,
                receiver_id,
                lat: site.lat,
                lon: site.lon,
            }))
        }
    }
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

async fn serve<D: Driver>(node: Arc<D>, config: LinkConfig) -> anyhow::Result<()> {
    let uplink = Uplink::new();
    node.start(uplink.clone());
    tokio::select! {
        () = link::run(node.clone(), uplink, config) => Ok(()),
        () = shutdown_signal() => {
            tracing::info!("shutdown signal received, stopping edge node");
            Ok(())
        }
    }
}
