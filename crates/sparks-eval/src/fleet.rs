use anyhow::{Context, Result};
use serde_json::Value;

pub fn canonical_band(band: &str) -> &str {
    match band.trim() {
        "ham_2m" | "ham:2m" => "2m",
        "ism_433" => "ism433",
        other => other,
    }
}

pub fn active_receiver_ids(fleet: &Value) -> Result<Vec<String>> {
    fleet["receivers"]
        .as_array()
        .context("fleet lacks receivers array")?
        .iter()
        .filter(|r| r["connected"] == true)
        .map(|r| {
            r["receiver_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .context("connected receiver lacks receiver_id")
        })
        .collect()
}

pub fn eval_profile(stem: &str) -> String {
    format!("eval:{stem}_{}", sparks_proto::new_uuid_v7().simple())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn accepts_old_band_tags_and_discovers_connected_receivers() {
        for (alias, tag) in [("ism_433", "ism433"), ("ham_2m", "2m")] {
            assert_eq!(canonical_band(alias), tag);
            assert_eq!(canonical_band(tag), tag);
        }
        let fleet = json!({"receivers":[{"connected":true,"receiver_id":"roof-a"},
            {"connected":false,"receiver_id":"old"},{"connected":true,"receiver_id":"van"}]});
        assert_eq!(active_receiver_ids(&fleet).unwrap(), ["roof-a", "van"]);
    }

    #[test]
    fn concurrent_profiles_are_distinct_and_fit_the_core_name_limit() {
        let name = eval_profile("agent_airband_kphx");
        assert!(name.starts_with("eval:") && name.len() <= 64);
        assert_ne!(name, eval_profile("agent_airband_kphx"));
    }
}
