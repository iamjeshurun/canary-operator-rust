//! Proxy-side telemetry: per-backend request and 5xx counters scraped from Traefik's Prometheus
//! endpoint through the Kubernetes API proxy. Attribution does not depend on response headers.
use kube::api::{Api, ListParams};
use kube::Client;
use k8s_openapi::api::core::v1::Pod;

#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct Counts {
    pub requests: u64,
    pub errors: u64,
    /// Requests slower than the latency threshold (by the nearest Traefik histogram bucket).
    #[serde(default)]
    pub slow: u64,
    /// The stable release's requests and slow requests over the same window: the latency reference,
    /// so a host-wide slowdown that hits both releases is not blamed on the canary.
    #[serde(default)]
    pub ref_requests: u64,
    #[serde(default)]
    pub ref_slow: u64,
}

impl Counts {
    pub fn slow_share(&self) -> f64 { if self.requests == 0 { 0.0 } else { self.slow as f64 / self.requests as f64 } }
    pub fn ref_slow_share(&self) -> f64 { if self.ref_requests == 0 { 0.0 } else { self.ref_slow as f64 / self.ref_requests as f64 } }
}

impl Counts {
    /// Requests since `base`. If either counter went backwards the series was reset (Traefik
    /// restarted or re-created the service), so, as Prometheus' increase() does, the current value
    /// is the count since the reset.
    pub fn since(self, base: Counts) -> Counts {
        let reset = self.requests < base.requests || self.errors < base.errors || self.slow < base.slow
            || self.ref_requests < base.ref_requests || self.ref_slow < base.ref_slow;
        if reset {
            self
        } else {
            Counts { requests: self.requests - base.requests, errors: self.errors - base.errors, slow: self.slow - base.slow,
                     ref_requests: self.ref_requests - base.ref_requests, ref_slow: self.ref_slow - base.ref_slow }
        }
    }
}

/// Smallest Traefik histogram bound (seconds) at or above the latency threshold. Traefik's default
/// buckets are 0.1, 0.3, 1.2 and 5 s, so thresholds between bounds are measured at the next bound.
pub fn slow_bound(p95_ms: f64, bounds: &[f64]) -> Option<f64> {
    bounds.iter().copied().filter(|b| *b * 1000.0 >= p95_ms).fold(None, |m, b| Some(m.map_or(b, |x: f64| x.min(b))))
}

/// Sum `traefik_service_requests_total` for one Traefik service name, counting 5xx as errors, and
/// count requests slower than the bucket bound chosen for `p95_ms` from the duration histogram.
pub fn parse(text: &str, service: &str, p95_ms: f64) -> Counts {
    let mut c = parse_requests(text, service);
    let mut buckets: std::collections::BTreeMap<String, u64> = Default::default();
    for line in text.lines().filter(|l| l.starts_with("traefik_service_request_duration_seconds_bucket{")) {
        let Some((labels, value)) = line.rsplit_once("} ") else { continue };
        if !labels.contains(&format!("service=\"{service}\"")) {
            continue;
        }
        let Some(le) = labels.split("le=\"").nth(1).and_then(|r| r.split('"').next()) else { continue };
        *buckets.entry(le.to_string()).or_default() += value.trim().parse::<f64>().unwrap_or(0.0) as u64;
    }
    let bounds: Vec<f64> = buckets.keys().filter_map(|k| k.parse().ok()).filter(|b: &f64| b.is_finite()).collect();
    if let (Some(total), Some(bound)) = (buckets.get("+Inf"), slow_bound(p95_ms, &bounds)) {
        let within = buckets.iter().find(|(k, _)| k.parse::<f64>().ok() == Some(bound)).map(|(_, v)| *v).unwrap_or(0);
        c.slow = total.saturating_sub(within);
    }
    c
}

fn parse_requests(text: &str, service: &str) -> Counts {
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

pub fn stable_service(namespace: &str, rollout: &str) -> String {
    format!("{namespace}-{rollout}-stable-8000@kubernetescrd")
}

/// Canary counts with the stable release's request and slow counts attached as the reference.
pub fn parse_pair(text: &str, namespace: &str, target: &str, p95_ms: f64) -> Counts {
    let mut c = parse(text, &canary_service(namespace, target), p95_ms);
    let s = parse(text, &stable_service(namespace, target), p95_ms);
    c.ref_requests = s.requests;
    c.ref_slow = s.slow;
    c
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
        let c = parse(SAMPLE, &canary_service("default", "ip"), 300.0);
        assert_eq!(c, Counts { requests: 55, errors: 12, slow: 0, ..Default::default() });
    }

    #[test]
    fn slow_requests_from_the_histogram() {
        let h = r#"traefik_service_request_duration_seconds_bucket{code="201",method="POST",protocol="http",service="s",le="0.1"} 50
traefik_service_request_duration_seconds_bucket{code="201",method="POST",protocol="http",service="s",le="0.3"} 80
traefik_service_request_duration_seconds_bucket{code="201",method="POST",protocol="http",service="s",le="1.2"} 95
traefik_service_request_duration_seconds_bucket{code="201",method="POST",protocol="http",service="s",le="5"} 100
traefik_service_request_duration_seconds_bucket{code="201",method="POST",protocol="http",service="s",le="+Inf"} 100
traefik_service_request_duration_seconds_bucket{code="500",method="POST",protocol="http",service="s",le="0.1"} 10
traefik_service_request_duration_seconds_bucket{code="500",method="POST",protocol="http",service="s",le="0.3"} 10
traefik_service_request_duration_seconds_bucket{code="500",method="POST",protocol="http",service="s",le="1.2"} 10
traefik_service_request_duration_seconds_bucket{code="500",method="POST",protocol="http",service="s",le="5"} 10
traefik_service_request_duration_seconds_bucket{code="500",method="POST",protocol="http",service="s",le="+Inf"} 10
"#;
        assert_eq!(parse(h, "s", 300.0).slow, 20);
        assert_eq!(parse(h, "s", 500.0).slow, 5, "500 ms is measured at the 1.2 s bound");
        assert_eq!(slow_bound(300.0, &[0.1, 0.3, 1.2, 5.0]), Some(0.3));
        assert_eq!(slow_bound(9000.0, &[0.1, 5.0]), None);
    }

    #[test]
    fn lag_returns_only_samples_at_least_lag_old() {
        use chrono::TimeZone;
        let t = |s| chrono::Utc.with_ymd_and_hms(2026, 12, 10, 0, 0, 0).unwrap() + chrono::Duration::seconds(s);
        let at = |s, n| Sample { counts: Counts { requests: n, errors: 0, slow: 0, ..Default::default() }, observed_at: t(s) };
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
        let now = Counts { requests: 55, errors: 12, slow: 0, ..Default::default() };
        assert_eq!(now.since(Counts { requests: 50, errors: 10, slow: 0, ..Default::default() }), Counts { requests: 5, errors: 2, slow: 0, ..Default::default() });
        assert_eq!(now.since(Counts { requests: 60, errors: 0, slow: 0, ..Default::default() }), now, "reset: count since the reset");
    }
}
