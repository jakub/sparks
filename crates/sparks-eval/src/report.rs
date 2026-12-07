use std::future::Future;
use std::time::Instant;

use serde::Serialize;
use serde_json::{Map, Value};

pub struct Outcome {
    pub detail: String,
    pub metrics: Map<String, Value>,
}

impl Outcome {
    pub fn new(detail: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
            metrics: Map::new(),
        }
    }

    pub fn metric(mut self, key: &str, value: impl Into<Value>) -> Self {
        self.metrics.insert(key.to_string(), value.into());
        self
    }
}

#[derive(Debug, Serialize)]
pub struct Check {
    pub suite: &'static str,
    pub name: String,
    pub passed: bool,
    pub ms: f64,
    pub detail: String,
    pub metrics: Map<String, Value>,
}

#[derive(Debug, Default)]
pub struct Scorecard {
    pub checks: Vec<Check>,
}

impl Scorecard {
    pub fn record(
        &mut self,
        suite: &'static str,
        name: &str,
        started: Instant,
        result: anyhow::Result<Outcome>,
    ) {
        self.record_ms(
            suite,
            name,
            started.elapsed().as_secs_f64() * 1000.0,
            result,
        );
    }

    pub fn record_ms(
        &mut self,
        suite: &'static str,
        name: &str,
        ms: f64,
        result: anyhow::Result<Outcome>,
    ) {
        let (passed, detail, metrics) = match result {
            Ok(o) => (true, o.detail, o.metrics),
            Err(e) => (false, format!("{e:#}"), Map::new()),
        };
        self.checks.push(Check {
            suite,
            name: name.to_string(),
            passed,
            ms,
            detail,
            metrics,
        });
    }

    pub fn run_sync(
        &mut self,
        suite: &'static str,
        name: &str,
        f: impl FnOnce() -> anyhow::Result<Outcome>,
    ) {
        let started = Instant::now();
        let result = f();
        self.record(suite, name, started, result);
    }

    pub async fn run<F>(&mut self, suite: &'static str, name: &str, fut: F)
    where
        F: Future<Output = anyhow::Result<Outcome>>,
    {
        let started = Instant::now();
        let result = fut.await;
        self.record(suite, name, started, result);
    }

    pub fn passed(&self) -> usize {
        self.checks.iter().filter(|c| c.passed).count()
    }

    pub fn all_passed(&self) -> bool {
        !self.checks.is_empty() && self.passed() == self.checks.len()
    }

    pub fn print(&self) {
        const DETAIL_MAX: usize = 96;
        let name_w = self
            .checks
            .iter()
            .map(|c| c.name.len())
            .max()
            .unwrap_or(5)
            .max(5);
        let suite_w = 7;
        let rule = "-".repeat(suite_w + name_w + DETAIL_MAX + 22);
        println!("{rule}");
        println!(
            "{:<suite_w$}  {:<name_w$}  {:<4}  {:>9}  detail",
            "suite", "check", "", "ms"
        );
        println!("{rule}");
        for c in &self.checks {
            let mark = if c.passed { "PASS" } else { "FAIL" };
            println!(
                "{:<suite_w$}  {:<name_w$}  {mark}  {:>9.1}  {}",
                c.suite,
                c.name,
                c.ms,
                clip(&c.detail, DETAIL_MAX)
            );
        }
        println!("{rule}");
        let total_ms: f64 = self.checks.iter().map(|c| c.ms).sum();
        println!(
            "{}/{} checks passed in {:.2}s -> {}",
            self.passed(),
            self.checks.len(),
            total_ms / 1000.0,
            if self.all_passed() { "PASS" } else { "FAIL" }
        );
    }
}

fn clip(s: &str, max: usize) -> String {
    let flat: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= max {
        flat
    } else {
        let cut: String = flat.chars().take(max - 1).collect();
        format!("{cut}…")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scorecard_fails_on_any_failure_or_when_empty() {
        let mut sc = Scorecard::default();
        assert!(!sc.all_passed());
        sc.run_sync("t", "ok", || Ok(Outcome::new("fine").metric("k", 1)));
        assert!(sc.all_passed());
        sc.run_sync("t", "bad", || anyhow::bail!("boom"));
        assert!(!sc.all_passed());
        assert_eq!((sc.passed(), sc.checks.len()), (1, 2));
        assert_eq!(sc.checks[0].metrics["k"], 1);
        assert_eq!(sc.checks[1].detail, "boom");
    }

    #[test]
    fn clip_flattens_and_truncates() {
        assert_eq!(clip("a\n  b", 10), "a b");
        assert_eq!(clip("abcdef", 4), "abc…");
    }
}
