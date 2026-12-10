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
#[command(name = "sparks-node", version, about = "Sparks edge node")]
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
        /// Receivers sharing a site tag are taken to share a site. Unset or empty, the node is
        /// its own site and tags with its node id.
        #[arg(long, default_value = "", env = "SPARKS_SITE_TAG")]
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
        /// Optional PEM CA certificate to trust when dialing sparks-core over https://.
        #[arg(long, env = "SPARKS_CA_CERT")]
        ca_cert: Option<PathBuf>,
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
        /// Optional PEM CA certificate to trust when dialing sparks-core over https://.
        #[arg(long, env = "SPARKS_CA_CERT")]
        ca_cert: Option<PathBuf>,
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

/// The site's coordinates. Left unset, or set empty as the compose files pass them, the node
/// claims no site: ADS-B decodes positions anywhere and Core locates the site from them.
#[derive(clap::Args, Clone, Copy)]
struct SiteArgs {
    #[arg(long, default_value = "", env = "SPARKS_SITE_LAT", allow_hyphen_values = true, value_parser = latitude)]
    lat: f64,
    #[arg(long, default_value = "", env = "SPARKS_SITE_LON", allow_hyphen_values = true, value_parser = longitude)]
    lon: f64,
}

fn coordinate(raw: &str, unset: f64, limit: f64) -> Result<f64, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(unset);
    }
    let value: f64 = raw.parse().map_err(|e| format!("{e}"))?;
    if !value.is_finite() || value.abs() > limit {
        return Err(format!("{value} is outside ±{limit}"));
    }
    Ok(value)
}

fn latitude(raw: &str) -> Result<f64, String> {
    coordinate(raw, DEFAULT_SITE_LAT, 90.0)
}

fn longitude(raw: &str) -> Result<f64, String> {
    coordinate(raw, DEFAULT_SITE_LON, 180.0)
}

/// The virtual node synthesizes Phoenix's RF, so the Phoenix bootstrap watches can select it.
const VIRTUAL_SITE_TAG: &str = "PHX";

fn run_site_tag(mode: Mode, node_id: &str, site_tag: &str) -> String {
    match (site_tag.trim(), mode) {
        ("", Mode::Virtual) => VIRTUAL_SITE_TAG.to_string(),
        ("", Mode::Hardware) => node_id.to_string(),
        (tag, _) => tag.to_string(),
    }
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
            ca_cert,
            gain_db,
            serial,
            virtual_stubs,
            no_hardware,
            receiver_config,
            site,
        } => {
            let site_tag = run_site_tag(mode, &node_id, &site_tag);
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            let config = LinkConfig {
                core_url,
                node_token,
                ca_cert,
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
            ca_cert,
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
                ca_cert,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn site(args: &[&str]) -> Result<(f64, f64), clap::Error> {
        let argv = ["sparks-node", "replay-corpus", "--manifest", "m.json"]
            .into_iter()
            .chain(args.iter().copied());
        match Cli::try_parse_from(argv)?.command {
            Command::ReplayCorpus { site, .. } => Ok((site.lat, site.lon)),
            _ => unreachable!(),
        }
    }

    #[test]
    fn an_empty_or_absent_site_is_no_site() {
        assert_eq!(site(&[]).unwrap(), (DEFAULT_SITE_LAT, DEFAULT_SITE_LON));
        assert_eq!(
            site(&["--lat", "", "--lon", " "]).unwrap(),
            (DEFAULT_SITE_LAT, DEFAULT_SITE_LON)
        );
        assert_eq!(
            site(&["--lat", "51.5", "--lon", "-0.12"]).unwrap(),
            (51.5, -0.12)
        );
        assert!(site(&["--lat", "91"]).is_err());
        assert!(site(&["--lon", "east"]).is_err());
    }

    fn run_site(mode: &str, args: &[&str]) -> String {
        let mode = format!("--mode={mode}");
        let argv = ["sparks-node", "run", mode.as_str(), "--node-id=node-west"]
            .into_iter()
            .chain(args.iter().copied());
        match Cli::try_parse_from(argv).unwrap().command {
            Command::Run {
                mode,
                node_id,
                site_tag,
                ..
            } => run_site_tag(mode, &node_id, &site_tag),
            _ => unreachable!(),
        }
    }

    #[test]
    fn a_node_with_no_site_tag_is_its_own_site() {
        assert_eq!(run_site("hardware", &[]), "node-west");
        assert_eq!(run_site("hardware", &["--site-tag", " "]), "node-west");
        assert_eq!(run_site("hardware", &["--site-tag", "PHX"]), "PHX");
    }

    #[test]
    fn the_virtual_demo_node_is_in_phoenix_unless_told_otherwise() {
        assert_eq!(run_site("virtual", &[]), "PHX");
        assert_eq!(run_site("virtual", &["--site-tag", " "]), "PHX");
        assert_eq!(run_site("virtual", &["--site-tag", "DEN"]), "DEN");
    }
}
