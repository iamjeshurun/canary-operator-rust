//! The `Rollout` custom resource (SPEC-04).
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(CustomResource, Deserialize, Serialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "canary.flagship.dev",
    version = "v1alpha1",
    kind = "Rollout",
    namespaced,
    status = "RolloutStatus",
    shortname = "ro",
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Weight","type":"integer","jsonPath":".status.canaryWeight"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct RolloutSpec {
    pub stable_image: String,
    pub canary_image: String,
    /// Canary traffic percentages, in order. Each must be 1..=100 and strictly increasing.
    pub steps: Vec<u8>,
    pub metrics: MetricThresholds,
    #[serde(default)]
    pub policy: Policy,
    pub deadline_s: u64,
    /// Minimum healthy time at each step before advancing.
    #[serde(default = "default_step_interval")]
    pub step_interval_s: u64,
    /// Canary requests a step must observe before any decision (fixed policy).
    #[serde(default = "default_min_requests")]
    pub min_requests: u64,
    /// Metrics older than this are stale: the operator holds instead of acting on them.
    #[serde(default = "default_max_metric_age")]
    pub max_metric_age_s: u64,
    /// Name of the routed target (Deployments, Services, TraefikService). Defaults to the Rollout
    /// name; two Rollouts with the same target are serialized by an ownership fence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// Container and Service port exposed by both releases. Defaults to 8000.
    #[serde(default = "default_port")]
    pub port: u16,
    /// HTTP readiness probe path. Defaults to "/ready".
    #[serde(default = "default_readiness_path")]
    pub readiness_path: String,
    /// Environment variable name injected with the image tag release ID. Defaults to
    /// "INSIGHTPULSE_RELEASE_ID"; set to null to omit release injection.
    #[serde(default = "default_release_env")]
    pub release_env: Option<String>,
    /// Extra environment variables injected into both stable and canary containers.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

fn default_max_metric_age() -> u64 { 15 }
fn default_step_interval() -> u64 { 30 }
fn default_min_requests() -> u64 { 20 }
fn default_port() -> u16 { 8000 }
fn default_readiness_path() -> String { "/ready".into() }
fn default_release_env() -> Option<String> { Some("INSIGHTPULSE_RELEASE_ID".into()) }

#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MetricThresholds {
    pub error_rate: f64,
    pub p95_ms: f64,
}

#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Policy {
    #[default]
    Fixed,
    Evidence,
}

#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RolloutStatus {
    pub phase: String,
    pub step: usize,
    pub canary_weight: u8,
    /// metadata.generation this status was computed for.
    pub observed_generation: i64,
    /// When the current step began (RFC 3339) and the canary counters at that moment.
    #[serde(default)]
    pub step_started_at: String,
    #[serde(default)]
    pub baseline: crate::metrics::Counts,
    pub decisions: Vec<Decision>,
}

#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Decision {
    pub at: String,
    pub step: usize,
    pub action: String,
    pub reason: String,
    #[schemars(schema_with = "free_form_object")]
    pub evidence: serde_json::Value,
}

/// Kubernetes structural schemas need a type; evidence is an open JSON object.
fn free_form_object(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({"type": "object", "x-kubernetes-preserve-unknown-fields": true})
}

impl RolloutSpec {
    pub fn validate(&self) -> Result<(), String> {
        if self.steps.is_empty() {
            return Err("steps must not be empty".into());
        }
        if self.steps.iter().any(|w| *w == 0 || *w > 100) {
            return Err("each step must be within 1..=100".into());
        }
        if self.steps.windows(2).any(|w| w[0] >= w[1]) {
            return Err("steps must be strictly increasing".into());
        }
        if !(0.0..=1.0).contains(&self.metrics.error_rate) || self.metrics.p95_ms <= 0.0 {
            return Err("metrics.errorRate must be within 0..=1 and metrics.p95Ms positive".into());
        }
        if self.port == 0 {
            return Err("port must be greater than 0".into());
        }
        if self.readiness_path.is_empty() || !self.readiness_path.starts_with('/') {
            return Err("readinessPath must be non-empty and start with '/'".into());
        }
        if self.release_env.as_deref().is_some_and(|s| s.trim().is_empty()) {
            return Err("releaseEnv must be non-empty when set".into());
        }
        Ok(())
    }
}

/// Release ID served by an image: its tag (`insightpulse:r002` -> `r002`).
pub fn release_of(image: &str) -> String {
    image.rsplit_once(':').map(|(_, t)| t).filter(|t| !t.contains('/')).unwrap_or("latest").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(steps: Vec<u8>) -> RolloutSpec {
        RolloutSpec {
            stable_image: "insightpulse:r001".into(),
            canary_image: "insightpulse:r002".into(),
            steps,
            metrics: MetricThresholds { error_rate: 0.05, p95_ms: 500.0 },
            policy: Policy::Fixed,
            deadline_s: 600,
            step_interval_s: 30,
            min_requests: 20,
            max_metric_age_s: 15,
            target: None,
            port: default_port(),
            readiness_path: default_readiness_path(),
            release_env: default_release_env(),
            env: BTreeMap::new(),
        }
    }

    #[test]
    fn validates_steps() {
        assert!(spec(vec![5, 25, 50, 100]).validate().is_ok());
        assert!(spec(vec![]).validate().is_err());
        assert!(spec(vec![5, 5]).validate().is_err());
        assert!(spec(vec![0, 50]).validate().is_err());
        assert!(spec(vec![50, 101]).validate().is_err());
    }

    #[test]
    fn validates_port_and_readiness_path() {
        let mut s = spec(vec![10, 100]);
        s.port = 0;
        assert!(s.validate().is_err());

        let mut s = spec(vec![10, 100]);
        s.readiness_path = "".into();
        assert!(s.validate().is_err());

        let mut s = spec(vec![10, 100]);
        s.readiness_path = "healthz".into();
        assert!(s.validate().is_err());

        let mut s = spec(vec![10, 100]);
        s.release_env = Some("  ".into());
        assert!(s.validate().is_err());
    }

    #[test]
    fn deserializes_legacy_yaml_with_defaults() {
        let raw = r#"{
            "stableImage": "insightpulse:r001",
            "canaryImage": "insightpulse:r002",
            "steps": [5, 25, 50, 100],
            "metrics": {"errorRate": 0.05, "p95Ms": 500},
            "deadlineS": 600
        }"#;
        let parsed: RolloutSpec = serde_json::from_str(raw).unwrap();
        assert_eq!(parsed.port, 8000);
        assert_eq!(parsed.readiness_path, "/ready");
        assert_eq!(parsed.release_env.as_deref(), Some("INSIGHTPULSE_RELEASE_ID"));
        assert!(parsed.env.is_empty());
        assert!(parsed.validate().is_ok());

        let disabled: RolloutSpec = serde_json::from_str(r#"{
            "stableImage": "nginx:1.27",
            "canaryImage": "nginx:1.28",
            "steps": [10, 100],
            "metrics": {"errorRate": 0.05, "p95Ms": 500},
            "deadlineS": 600,
            "port": 8080,
            "readinessPath": "/healthz",
            "releaseEnv": null,
            "env": {"APP_MODE": "prod"}
        }"#).unwrap();
        assert_eq!(disabled.port, 8080);
        assert_eq!(disabled.readiness_path, "/healthz");
        assert_eq!(disabled.release_env, None);
        assert_eq!(disabled.env.get("APP_MODE").map(String::as_str), Some("prod"));
        assert!(disabled.validate().is_ok());
    }

    #[test]
    fn release_comes_from_the_tag() {
        assert_eq!(release_of("insightpulse:r002"), "r002");
        assert_eq!(release_of("localhost:5000/insightpulse"), "latest");
        assert_eq!(release_of("insightpulse"), "latest");
    }
}
