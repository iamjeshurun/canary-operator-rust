//! Proxy-side telemetry: per-backend request and 5xx counters scraped from Traefik's Prometheus
//! endpoint through the Kubernetes API proxy. Attribution does not depend on response headers.
use k8s_openapi::api::core::v1::Pod;
use kube::api::{Api, ListParams};
use kube::Client;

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

/// Resolved Traefik histogram bound in milliseconds for `p95_ms`, when the histogram has a matching bucket.
#[cfg_attr(not(test), allow(dead_code))]
pub fn effective_p95_bound_ms(text: &str, service: &str, p95_ms: f64) -> Option<f64> {
    parse_with_bound(text, service, p95_ms).1
}

struct MetricLine<'a> {
    name: &'a str,
    labels: Vec<(&'a str, String)>,
    value: u64,
}

impl<'a> MetricLine<'a> {
    fn label(&self, key: &str) -> Option<&str> {
        self.labels.iter().find(|(k, _)| *k == key).map(|(_, v)| v.as_str())
    }
}

/// Strict Prometheus text-exposition parser for labeled sample lines:
/// `<name>{k="v",...} <number>[ <timestamp>]`.
fn parse_metric_line(raw: &str) -> Option<MetricLine<'_>> {
    let line = raw.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let brace_open = line.find('{')?;
    let name = line[..brace_open].trim();
    if name.is_empty() || name.bytes().any(|b| !(b.is_ascii_alphanumeric() || b == b'_' || b == b':')) {
        return None;
    }

    let bytes = line.as_bytes();
    let mut i = brace_open + 1;
    let mut labels = Vec::new();
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            return None;
        }
        if bytes[i] == b'}' {
            i += 1;
            break;
        }
        let key_start = i;
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
            i += 1;
        }
        let key = &line[key_start..i];
        if key.is_empty() || key.as_bytes()[0].is_ascii_digit() {
            return None;
        }
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            return None;
        }
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'"' {
            return None;
        }
        i += 1;
        let mut val = String::new();
        let mut closed = false;
        while i < bytes.len() {
            let ch = line[i..].chars().next()?;
            i += ch.len_utf8();
            if ch == '"' {
                closed = true;
                break;
            }
            if ch == '\\' {
                let esc = line[i..].chars().next()?;
                i += esc.len_utf8();
                match esc {
                    '\\' => val.push('\\'),
                    '"' => val.push('"'),
                    'n' => val.push('\n'),
                    other => {
                        val.push('\\');
                        val.push(other);
                    }
                }
            } else {
                val.push(ch);
            }
        }
        if !closed {
            return None;
        }
        labels.push((key, val));
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            return None;
        }
        if bytes[i] == b',' {
            i += 1;
        } else if bytes[i] == b'}' {
            i += 1;
            break;
        } else {
            return None;
        }
    }

    let rest = line[i..].trim_start();
    let val_tok = rest.split_whitespace().next()?;
    let parsed: f64 = val_tok.parse().ok()?;
    if !parsed.is_finite() || parsed < 0.0 || parsed > (u64::MAX as f64) {
        return None;
    }
    Some(MetricLine { name, labels, value: parsed.round() as u64 })
}

fn is_5xx(code: &str) -> bool {
    code.len() == 3 && code.starts_with('5') && code.bytes().all(|b| b.is_ascii_digit())
}

/// Sum `traefik_service_requests_total` and duration buckets for `service`, returning `(Counts, effective_p95_bound_ms)`.
pub fn parse_with_bound(text: &str, service: &str, p95_ms: f64) -> (Counts, Option<f64>) {
    let mut c = Counts::default();
    let mut buckets: std::collections::BTreeMap<String, u64> = Default::default();
    for raw in text.lines() {
        let Some(m) = parse_metric_line(raw) else { continue };
        if m.label("service") != Some(service) {
            continue;
        }
        match m.name {
            "traefik_service_requests_total" => {
                c.requests += m.value;
                if m.label("code").is_some_and(is_5xx) {
                    c.errors += m.value;
                }
            }
            "traefik_service_request_duration_seconds_bucket" => {
                if let Some(le) = m.label("le") {
                    *buckets.entry(le.to_string()).or_default() += m.value;
                }
            }
            _ => {}
        }
    }
    let bounds: Vec<f64> = buckets.keys().filter_map(|k| k.parse().ok()).filter(|b: &f64| b.is_finite()).collect();
    let chosen_s = slow_bound(p95_ms, &bounds);
    if let (Some(total), Some(bound)) = (buckets.get("+Inf"), chosen_s) {
        let within = buckets.iter().find(|(k, _)| k.parse::<f64>().ok() == Some(bound)).map(|(_, v)| *v).unwrap_or(0);
        c.slow = total.saturating_sub(within);
    }
    (c, chosen_s.map(|b| b * 1000.0))
}

/// Sum `traefik_service_requests_total` for one Traefik service name, counting 5xx as errors, and
/// count requests slower than the bucket bound chosen for `p95_ms` from the duration histogram.
pub fn parse(text: &str, service: &str, p95_ms: f64) -> Counts {
    parse_with_bound(text, service, p95_ms).0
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
    samples: std::sync::Mutex<std::collections::VecDeque<(Sample, Option<f64>)>>,
}

impl Lagged {
    pub fn from_env() -> Self {
        let lag_s = std::env::var("METRICS_LAG_S").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
        Lagged { lag_s, samples: Default::default() }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn push_and_get(&self, sample: Sample) -> Option<Sample> {
        self.push_and_get_with_bound(sample, None).map(|(s, _)| s)
    }

    pub fn push_and_get_with_bound(&self, sample: Sample, bound_ms: Option<f64>) -> Option<(Sample, Option<f64>)> {
        let mut q = self.samples.lock().unwrap();
        q.push_back((sample, bound_ms));
        let cutoff = sample.observed_at - chrono::Duration::seconds(self.lag_s);
        while q.len() > 1 && q[1].0.observed_at <= cutoff {
            q.pop_front();
        }
        q.front().copied().filter(|(s, _)| s.observed_at <= cutoff)
    }
}

pub fn canary_service_for_port(namespace: &str, rollout: &str, port: u16) -> String {
    format!("{namespace}-{rollout}-canary-{port}@kubernetescrd")
}

pub fn stable_service_for_port(namespace: &str, rollout: &str, port: u16) -> String {
    format!("{namespace}-{rollout}-stable-{port}@kubernetescrd")
}

#[cfg_attr(not(test), allow(dead_code))]
pub fn canary_service(namespace: &str, rollout: &str) -> String {
    canary_service_for_port(namespace, rollout, 8000)
}

#[cfg_attr(not(test), allow(dead_code))]
pub fn stable_service(namespace: &str, rollout: &str) -> String {
    stable_service_for_port(namespace, rollout, 8000)
}

/// Canary counts with the stable release's request and slow counts attached as the reference,
/// plus the resolved Traefik histogram bound in ms.
pub fn parse_pair_for_port(text: &str, namespace: &str, target: &str, port: u16, p95_ms: f64) -> (Counts, Option<f64>) {
    let (mut c, bound_ms) = parse_with_bound(text, &canary_service_for_port(namespace, target, port), p95_ms);
    let s = parse(text, &stable_service_for_port(namespace, target, port), p95_ms);
    c.ref_requests = s.requests;
    c.ref_slow = s.slow;
    (c, bound_ms)
}

#[cfg_attr(not(test), allow(dead_code))]
pub fn parse_pair(text: &str, namespace: &str, target: &str, p95_ms: f64) -> Counts {
    parse_pair_for_port(text, namespace, target, 8000, p95_ms).0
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
        let s = parse(SAMPLE, &stable_service("default", "ip"), 300.0);
        assert_eq!(s.requests, 900);
        let pair = parse_pair(SAMPLE, "default", "ip", 300.0);
        assert_eq!(pair.requests, 55);
        assert_eq!(pair.ref_requests, 900);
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
        let (c500, bound500) = parse_with_bound(h, "s", 500.0);
        assert_eq!(c500.slow, 5, "500 ms is measured at the 1.2 s bound");
        assert_eq!(bound500, Some(1200.0));
        assert_eq!(effective_p95_bound_ms(h, "s", 500.0), Some(1200.0));
        assert_eq!(slow_bound(300.0, &[0.1, 0.3, 1.2, 5.0]), Some(0.3));
        assert_eq!(slow_bound(9000.0, &[0.1, 5.0]), None);
    }

    #[test]
    fn strict_parser_handles_prefix_collisions_labels_escapes_and_bad_values() {
        let m = r#"# HELP traefik_service_requests_total requests
# TYPE traefik_service_requests_total counter

traefik_service_requests_total{service="svc",code="200",route="v5",note="code=\"500\""} 10
traefik_service_requests_total{route="v5",code="503",service="svc"} 2
traefik_service_requests_total{service="svc-canary",code="500"} 99
traefik_service_requests_total{service="svc",code="50"} 4
traefik_service_requests_total{service="svc",code="5000"} 7
traefik_service_requests_total{service="svc",code="500"} -3
traefik_service_requests_total{service="svc",code="500"} NaN
traefik_service_requests_total{service="svc",code="500"} +Inf
traefik_service_requests_total{service="svc",code="500"} not_a_number
traefik_service_requests_total{service="svc",code="200"} 5 1700000000000
"#;
        // Valid rows for "svc": 10 (code 200) + 2 (code 503) + 4 (code 50, non-3-digit) + 7 (code 5000, non-3-digit) + 5 (with timestamp) = 28; errors = 2.
        let c = parse(m, "svc", 300.0);
        assert_eq!(c.requests, 28);
        assert_eq!(c.errors, 2);

        let custom = parse_pair_for_port(
            "traefik_service_requests_total{service=\"ns-app-canary-9090@kubernetescrd\",code=\"200\"} 12\n\
             traefik_service_requests_total{service=\"ns-app-stable-9090@kubernetescrd\",code=\"200\"} 88\n",
            "ns",
            "app",
            9090,
            300.0,
        ).0;
        assert_eq!(custom.requests, 12);
        assert_eq!(custom.ref_requests, 88);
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
