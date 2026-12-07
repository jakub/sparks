mod live;
mod offline;
mod report;

use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use clap::{Parser, ValueEnum};
use serde_json::json;

use report::Scorecard;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Suite {
    All,
    Offline,
    Live,
}

#[derive(Debug, Parser)]
#[command(
    name = "sparks-eval",
    version,
    about = "SPARKS benchmark and verification runner"
)]
struct Args {
    /// Defaults to `all` when --core-url is given, otherwise `offline`.
    #[arg(long, value_enum)]
    suite: Option<Suite>,
    /// Base URL of a running sparks-core, e.g. http://127.0.0.1:8080
    #[arg(long)]
    core_url: Option<String>,
    #[arg(long, env = "SPARKS_MCP_TOKEN", hide_env_values = true)]
    mcp_token: Option<String>,
    #[arg(long)]
    json_out: Option<std::path::PathBuf>,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("sparks-eval: {e:#}");
            ExitCode::from(2)
        }
    }
}

async fn run() -> Result<bool> {
    let args = Args::parse();
    let suite = args.suite.unwrap_or(if args.core_url.is_some() {
        Suite::All
    } else {
        Suite::Offline
    });
    let core_url = args.core_url.as_deref().filter(|u| !u.trim().is_empty());
    if matches!(suite, Suite::All | Suite::Live) && core_url.is_none() {
        bail!(
            "--suite {} needs --core-url",
            format!("{suite:?}").to_lowercase()
        );
    }

    let mut sc = Scorecard::default();
    if matches!(suite, Suite::All | Suite::Offline) {
        offline::run(&mut sc);
    }
    if matches!(suite, Suite::All | Suite::Live)
        && let Some(url) = core_url
    {
        live::run(&mut sc, url, args.mcp_token.as_deref()).await;
    }

    sc.print();

    if let Some(path) = &args.json_out {
        let doc = json!({
            "generated_at": chrono::Utc::now().to_rfc3339(),
            "suite": format!("{suite:?}").to_lowercase(),
            "core_url": core_url,
            "passed": sc.passed(),
            "total": sc.checks.len(),
            "all_passed": sc.all_passed(),
            "checks": sc.checks,
        });
        std::fs::write(path, serde_json::to_vec_pretty(&doc)?)
            .with_context(|| format!("writing {}", path.display()))?;
    }
    Ok(sc.all_passed())
}
