mod bench;
mod capture;
mod control;
mod hardware;
mod link;
mod rtlsdr;
mod spool;
mod tap;
mod uplink;
mod util;
mod virtual_node;

use std::path::PathBuf;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};
use tracing_subscriber::EnvFilter;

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
        #[arg(long, default_value_t = DEFAULT_GAIN_DB)]
        gain_db: f32,
        #[arg(long)]
        serial: Option<String>,
    },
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
            gain_db,
            serial,
        } => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            let config = LinkConfig { core_url };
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
                    })?;
                    runtime.block_on(serve(node, config))
                }
            }
        }
    }
}

async fn serve<D: Driver>(node: Arc<D>, config: LinkConfig) -> anyhow::Result<()> {
    let uplink = Uplink::new();
    node.start(uplink.clone());
    tokio::select! {
        () = link::run(node.clone(), uplink, config) => Ok(()),
        signal = tokio::signal::ctrl_c() => {
            signal?;
            tracing::info!("interrupt received, shutting down");
            Ok(())
        }
    }
}
