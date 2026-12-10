//! Proxy-side telemetry: per-backend request and 5xx counters scraped from Traefik's Prometheus
//! endpoint through the Kubernetes API proxy. Attribution does not depend on response headers.
use kube::api::{Api, ListParams};
use kube::Client;
use k8s_openapi::api::core::v1::Pod;

#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct Counts {
    pub requests: u64,
    pub errors: u64,
}

impl Counts {
    /// Requests since `base`. If either counter went backwards the series was reset (Traefik
    /// restarted or re-created the service), so, as Prometheus' increase() does, the current value
    /// is the count since the reset.
    pub fn since(self, base: Counts) -> Counts {
        if self.requests < base.requests || self.errors < base.errors {
            self
        } else {
            Counts { requests: self.requests - base.requests, errors: self.errors - base.errors }
        }
    }
}

/// Sum `traefik_service_requests_total` for one Traefik service name, counting 5xx as errors.
pub fn parse(text: &str, service: &str) -> Counts {
    let mut c = Counts::default();
    for line in text.lines().filter(|l| l.starts_with("traefik_service_requests_total{")) {
        let Some((labels, value)) = line.rsplit_once("} ") else { continue };
        if !labels.contains(&format!("service=\"{service}\"")) {
            continue;
        }
        let n = value.trim().parse::<f64>().unwrap_or(0.0) as u64;
        c.requests += n;
        if labels.contains("code=\"5") {
            c.errors += n;
        }
    }
    c
}

/// One scrape result and when it was taken.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sample {
    pub counts: Counts,
    pub observed_at: chrono::DateTime<chrono::Utc>,
}

/// Test-only scrape lag (METRICS_LAG_S): hand out the newest sample at least `lag` old, as a slow
/// metrics pipeline would. With no lag this is the latest scrape.
#[derive(Default)]
pub struct Lagged {
    lag_s: i64,
    samples: std::sync::Mutex<std::collections::VecDeque<Sample>>,
}

impl Lagged {
    pub fn from_env() -> Self {
        let lag_s = std::env::var("METRICS_LAG_S").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
        Lagged { lag_s, samples: Default::default() }
    }

    pub fn push_and_get(&self, sample: Sample) -> Option<Sample> {
        let mut q = self.samples.lock().unwrap();
        q.push_back(sample);
        let cutoff = sample.observed_at - chrono::Duration::seconds(self.lag_s);
        while q.len() > 1 && q[1].observed_at <= cutoff {
            q.pop_front();
        }
        q.front().copied().filter(|s| s.observed_at <= cutoff)
    }
}

pub fn canary_service(namespace: &str, rollout: &str) -> String {
    format!("{namespace}-{rollout}-canary-8000@kubernetescrd")
}

pub async fn scrape(client: &Client) -> anyhow::Result<String> {
    let ns = std::env::var("TRAEFIK_NAMESPACE").unwrap_or_else(|_| "kube-system".into());
    let pods: Api<Pod> = Api::namespaced(client.clone(), &ns);
    let list = pods.list(&ListParams::default().labels("app.kubernetes.io/name=traefik")).await?;
    let pod = list.items.first().and_then(|p| p.metadata.name.clone()).ok_or_else(|| anyhow::anyhow!("no traefik pod"))?;
    let req = http::Request::get(format!("/api/v1/namespaces/{ns}/pods/{pod}:9100/proxy/metrics")).body(vec![])?;
    Ok(client.request_text(req).await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"# HELP traefik_service_requests_total x
traefik_service_requests_total{code="201",method="POST",protocol="http",service="default-ip-canary-8000@kubernetescrd"} 40
traefik_service_requests_total{code="500",method="POST",protocol="http",service="default-ip-canary-8000@kubernetescrd"} 10
traefik_service_requests_total{code="502",method="POST",protocol="http",service="default-ip-canary-8000@kubernetescrd"} 2
traefik_service_requests_total{code="201",method="POST",protocol="http",service="default-ip-stable-8000@kubernetescrd"} 900
traefik_service_requests_total{code="404",method="GET",protocol="http",service="default-ip-canary-8000@kubernetescrd"} 3
"#;

    #[test]
    fn counts_only_the_named_service_and_5xx_as_errors() {
        let c = parse(SAMPLE, &canary_service("default", "ip"));
        assert_eq!(c, Counts { requests: 55, errors: 12 });
    }

    #[test]
    fn lag_returns_only_samples_at_least_lag_old() {
        use chrono::TimeZone;
        let t = |s| chrono::Utc.with_ymd_and_hms(2026, 12, 10, 0, 0, 0).unwrap() + chrono::Duration::seconds(s);
        let at = |s, n| Sample { counts: Counts { requests: n, errors: 0 }, observed_at: t(s) };
        let lagged = Lagged { lag_s: 30, samples: Default::default() };
        assert_eq!(lagged.push_and_get(at(0, 1)), None);
        assert_eq!(lagged.push_and_get(at(20, 2)), None);
        assert_eq!(lagged.push_and_get(at(31, 3)), Some(at(0, 1)));
        assert_eq!(lagged.push_and_get(at(55, 4)), Some(at(20, 2)));
        let none = Lagged::default();
        assert_eq!(none.push_and_get(at(5, 9)), Some(at(5, 9)));
    }

    #[test]
    fn window_and_counter_reset() {
        let now = Counts { requests: 55, errors: 12 };
        assert_eq!(now.since(Counts { requests: 50, errors: 10 }), Counts { requests: 5, errors: 2 });
        assert_eq!(now.since(Counts { requests: 60, errors: 0 }), now, "reset: count since the reset");
    }
}
