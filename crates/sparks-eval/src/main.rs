mod agent_eval;
mod asr_eval;
mod corpus;
mod fleet;
mod live;
mod offline;
mod report;
#[cfg(test)]
mod test_http;

use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use clap::{Parser, ValueEnum};
use serde_json::json;

use report::Scorecard;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Suite {
    All,
    Offline,
    Corpus,
    Live,
    Asr,
    Agent,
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
    /// Base URL of a running whisper-server, e.g. http://127.0.0.1:8081
    #[arg(long, env = "SPARKS_ASR_URL")]
    asr_url: Option<String>,
    /// JSONL manifest of real recorded WAV clips for --suite asr.
    #[arg(long)]
    asr_manifest: Option<std::path::PathBuf>,
    /// Maximum word errors per reference word (insertions can make WER exceed 1).
    #[arg(long, default_value_t = 0.75)]
    max_wer: f64,
    /// Maximum fraction of noise clips that produce text.
    #[arg(long, default_value_t = 0.25)]
    max_hallucination_rate: f64,
    /// Run the raw / conditioned / conditioned+adsb_prompt ablation; pass
    /// --asr-ablation=false to run only the full pipeline variant.
    #[arg(
        long,
        num_args = 0..=1,
        default_missing_value = "true",
        default_value_t = true,
        action = clap::ArgAction::Set
    )]
    asr_ablation: bool,
    /// Agent under test for --suite agent; `scripted` is the deterministic reference agent.
    #[arg(long, value_enum, default_value_t = agent_eval::Provider::Scripted)]
    agent_provider: agent_eval::Provider,
    /// Defaults per provider when omitted.
    #[arg(long)]
    agent_model: Option<String>,
    /// Prefer SPARKS_AGENT_API_KEY (or ANTHROPIC_API_KEY / OPENAI_API_KEY / GEMINI_API_KEY) over passing secrets on the command line.
    #[arg(long, env = "SPARKS_AGENT_API_KEY", hide_env_values = true)]
    agent_api_key: Option<String>,
    /// Override the provider endpoint, e.g. an OpenAI-compatible Ollama/vLLM/LiteLLM URL.
    #[arg(long)]
    agent_base_url: Option<String>,
    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u64).range(1..))]
    agent_max_turns: u64,
    /// Grade an externally recorded agent run instead of driving one.
    #[arg(long)]
    grade_trace: Option<std::path::PathBuf>,
    /// Directory containing manifest.json, truth.json, and .cu8 captures for --suite corpus.
    #[arg(long, default_value = "data/corpus")]
    corpus_dir: std::path::PathBuf,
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

fn validate_asr(
    suite: Suite,
    asr_url: Option<&str>,
    manifest_supplied: bool,
    max_wer: f64,
    max_hallucination_rate: f64,
) -> Result<()> {
    if manifest_supplied && asr_url.is_none() {
        bail!("--asr-url (or SPARKS_ASR_URL) and --asr-manifest must be supplied together");
    }
    anyhow::ensure!(
        max_wer.is_finite() && max_wer >= 0.0,
        "--max-wer must be finite and nonnegative"
    );
    anyhow::ensure!(
        (0.0..=1.0).contains(&max_hallucination_rate),
        "--max-hallucination-rate must be between 0 and 1"
    );
    if suite == Suite::Asr && (asr_url.is_none() || !manifest_supplied) {
        bail!("--suite asr needs --asr-url (or SPARKS_ASR_URL) and --asr-manifest");
    }

    Ok(())
}

async fn run() -> Result<bool> {
    let args = Args::parse();
    let suite = args.suite.unwrap_or(if args.grade_trace.is_some() {
        Suite::Agent
    } else if args.core_url.is_some() {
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

    if suite == Suite::Agent && core_url.is_none() && args.grade_trace.is_none() {
        bail!("--suite agent needs --core-url or --grade-trace");
    }

    let asr_url = args
        .asr_url
        .as_deref()
        .map(str::trim)
        .filter(|u| !u.is_empty());
    validate_asr(
        suite,
        asr_url,
        args.asr_manifest.is_some(),
        args.max_wer,
        args.max_hallucination_rate,
    )?;

    let mut sc = Scorecard::default();
    let mut asr_report = None;
    let mut agent_report = None;
    if matches!(suite, Suite::All | Suite::Offline) {
        offline::run(&mut sc);
    }
    if matches!(suite, Suite::Corpus) {
        corpus::run(&mut sc, &args.corpus_dir);
    }
    if matches!(suite, Suite::All | Suite::Live)
        && let Some(url) = core_url
    {
        live::run(&mut sc, url, args.mcp_token.as_deref()).await;
    }

    if matches!(suite, Suite::Asr | Suite::All)
        && let (Some(url), Some(manifest)) = (asr_url, args.asr_manifest.as_deref())
    {
        let cfg = asr_eval::AsrConfig {
            asr_url: url,
            manifest,
            ablation: args.asr_ablation,
        };
        let started = std::time::Instant::now();
        match asr_eval::run(&cfg).await {
            Ok(report) => {
                for v in &report.variants {
                    let outcome = report::Outcome::new(format!(
                        "{} clips, WER {}%, callsign recall {}%, noise halluc {}%",
                        v.clips,
                        asr_eval::fmt_pct(v.wer_pct),
                        asr_eval::fmt_pct(v.callsign_recall_pct),
                        asr_eval::fmt_pct(v.noise_halluc_pct),
                    ))
                    .metric("wer_pct", v.wer_pct)
                    .metric("callsign_recall_pct", v.callsign_recall_pct)
                    .metric("noise_halluc_pct", v.noise_halluc_pct)
                    .metric("mean_ms", v.mean_ms)
                    .metric("rtf", v.rtf);
                    sc.record_ms(
                        "asr",
                        &format!("asr.{}", v.variant.name()),
                        v.total_ms,
                        v.check_thresholds(args.max_wer, args.max_hallucination_rate)
                            .map(|()| outcome),
                    );
                }
                report.print_table();
                asr_report = Some(report);
            }
            Err(e) => sc.record("asr", "asr.run", started, Err(e)),
        }
    }

    if matches!(suite, Suite::Agent | Suite::All) {
        let cfg = agent_eval::AgentConfig {
            core_url,
            mcp_token: args.mcp_token.as_deref(),
            provider: args.agent_provider,
            model: args.agent_model.as_deref(),
            api_key: args.agent_api_key.as_deref(),
            base_url: args.agent_base_url.as_deref(),
            max_turns: args.agent_max_turns as usize,
            grade_trace: args.grade_trace.as_deref(),
        };
        let started = std::time::Instant::now();
        match agent_eval::run(&cfg).await {
            Ok(report) => {
                report.record(&mut sc);
                report.print_table();
                agent_report = Some(report);
            }
            Err(e) => sc.record("agent", "agent.run", started, Err(e)),
        }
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
            "asr": asr_report,
            "agent": agent_report,
        });
        std::fs::write(path, serde_json::to_vec_pretty(&doc)?)
            .with_context(|| format!("writing {}", path.display()))?;
    }
    Ok(sc.all_passed())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incomplete_asr_options_and_invalid_limits_are_errors() {
        for suite in [Suite::All, Suite::Offline, Suite::Live, Suite::Agent] {
            assert!(validate_asr(suite, Some("http://asr"), false, 0.75, 0.25).is_ok());
            assert!(validate_asr(suite, None, true, 0.75, 0.25).is_err());
        }
        assert!(validate_asr(Suite::Asr, Some("http://asr"), false, 0.75, 0.25).is_err());
        assert!(validate_asr(Suite::Asr, None, true, 0.75, 0.25).is_err());
        for (wer, hallucinations) in [(f64::NAN, 0.0), (-0.1, 0.0), (1.2, 1.1)] {
            assert!(
                validate_asr(Suite::Asr, Some("http://asr"), true, wer, hallucinations).is_err()
            );
        }
        assert!(validate_asr(Suite::All, None, false, 0.75, 0.25).is_ok());
        assert!(validate_asr(Suite::Asr, None, false, 0.75, 0.25).is_err());
    }
}
