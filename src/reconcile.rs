//! Reconciler for `Rollout`: owns the stable and canary Deployments/Services and Traefik
//! routing with optimistic-concurrency ownership fencing, fixed/evidence rollout policies,
//! relative p95 latency checking, and restart-safe CRD status persistence.
use crate::crd::{release_of, Decision, Policy, Rollout, RolloutStatus};
use crate::metrics::{self, Counts, Sample};
use kube::api::{Api, ApiResource, DynamicObject, GroupVersionKind, Patch, PatchParams, PostParams};
use kube::runtime::controller::Action;
use kube::{Client, Resource, ResourceExt};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

pub const MANAGER: &str = "canary-operator";
pub const OWNER_ANNOTATION: &str = "canary.flagship.dev/owner";

pub fn target(ro: &Rollout) -> String {
    ro.spec.target.clone().unwrap_or_else(|| ro.name_any())
}

/// `name/uid/generation` of the Rollout that last wrote a target.
pub fn owner_token(ro: &Rollout) -> String {
    format!("{}/{}/{}", ro.name_any(), ro.uid().unwrap_or_default(), ro.metadata.generation.unwrap_or(0))
}

#[derive(Debug, PartialEq)]
pub enum Access {
    /// Apply to the target (it is ours, unowned, or its owner has finished).
    Own,
    /// Another Rollout is mid-rollout on this target: wait, change nothing.
    Blocked(String),
    /// A newer writer holds the target (a later generation of us, or someone who took over after
    /// we finished): never write again.
    FencedOut(String),
}

/// Ownership fence. `owner` is the target's annotation and whether that Rollout is still active
/// (exists with the same uid and is Progressing).
pub fn access(me: &Rollout, my_phase: &str, owner: Option<(&str, bool)>) -> Access {
    let Some((token, active)) = owner else { return Access::Own };
    let mut parts = token.rsplitn(3, '/');
    let (generation, uid) = (parts.next().and_then(|g| g.parse::<i64>().ok()).unwrap_or(0), parts.next().unwrap_or(""));
    let my_uid = me.uid().unwrap_or_default();
    if uid == my_uid {
        return if generation > me.metadata.generation.unwrap_or(0) { Access::FencedOut(token.into()) } else { Access::Own };
    }
    let finished = matches!(my_phase, "Promoted" | "RolledBack" | "Paused");
    if finished {
        Access::FencedOut(token.into())
    } else if active {
        Access::Blocked(token.into())
    } else {
        Access::Own
    }
}

#[derive(Debug, PartialEq)]
pub enum TraefikWriteOp {
    Create(DynamicObject),
    Replace(DynamicObject),
}

#[derive(Debug, PartialEq)]
pub enum ConflictOutcome {
    Blocked(String),
    FencedOut(String),
    ContendedRetry,
}

/// Build an atomic create (when absent) or optimistic-concurrency replace (carrying `resourceVersion`)
/// so concurrent reconcilers cannot silently overwrite each other via blind server-side apply.
pub fn plan_traefik_write(existing: Option<&DynamicObject>, namespace: &str, mut body: Value) -> Result<TraefikWriteOp, Error> {
    if let Some(meta) = body.get_mut("metadata").and_then(Value::as_object_mut) {
        meta.insert("namespace".into(), Value::String(namespace.to_string()));
        if let Some(cur) = existing {
            let rv = cur.metadata.resource_version.as_deref()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::Invalid("existing TraefikService is missing metadata.resourceVersion".into()))?;
            meta.insert("resourceVersion".into(), Value::String(rv.to_string()));
            let obj: DynamicObject = serde_json::from_value(body).map_err(|e| Error::Invalid(e.to_string()))?;
            return Ok(TraefikWriteOp::Replace(obj));
        }
    }
    let obj: DynamicObject = serde_json::from_value(body).map_err(|e| Error::Invalid(e.to_string()))?;
    Ok(TraefikWriteOp::Create(obj))
}

/// Classify what a losing reconciler should do after receiving 409 Conflict on TraefikService.
pub fn classify_conflict(me: &Rollout, my_phase: &str, latest_owner: Option<(&str, bool)>) -> ConflictOutcome {
    match access(me, my_phase, latest_owner) {
        Access::Blocked(by) => ConflictOutcome::Blocked(by),
        Access::FencedOut(by) => ConflictOutcome::FencedOut(by),
        Access::Own => ConflictOutcome::ContendedRetry,
    }
}

/// Apply the Blocked status transition once when losing ownership contention.
pub fn blocked_status(ro: &Rollout, by: &str, at: String) -> Option<RolloutStatus> {
    let mut st = ro.status.clone().unwrap_or_default();
    if st.phase == "Blocked" {
        return None;
    }
    st.phase = "Blocked".into();
    st.observed_generation = ro.metadata.generation.unwrap_or(0);
    st.decisions.push(Decision {
        at,
        step: 0,
        action: "blocked".into(),
        reason: format!("target {} is mid-rollout under {by}", target(ro)),
        evidence: json!({"owner": by}),
    });
    Some(st)
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("kube: {0}")]
    Kube(#[from] kube::Error),
    #[error("invalid rollout: {0}")]
    Invalid(String),
}

pub struct Ctx {
    pub client: Client,
    pub lagged: metrics::Lagged,
}

pub fn traefik(kind: &str, plural: &str) -> ApiResource {
    ApiResource::from_gvk_with_plural(&GroupVersionKind::gvk("traefik.io", "v1alpha1", kind), plural)
}

fn owner(ro: &Rollout) -> Value {
    json!([{
        "apiVersion": Rollout::api_version(&()), "kind": Rollout::kind(&()),
        "name": ro.name_any(), "uid": ro.uid().unwrap_or_default(),
        "controller": true, "blockOwnerDeletion": true
    }])
}

fn is_insightpulse_image(image: &str) -> bool {
    let no_digest = image.split_once('@').map(|(r, _)| r).unwrap_or(image);
    let segment = no_digest.rsplit('/').next().unwrap_or(no_digest);
    let name = segment.split_once(':').map(|(n, _)| n).unwrap_or(segment);
    name.eq_ignore_ascii_case("insightpulse")
}

fn container_env(ro: &Rollout, image: &str) -> Vec<Value> {
    let mut vars: Vec<Value> = Vec::new();
    let mut extra: BTreeMap<&str, &str> = ro.spec.env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();

    if let Some(release_var) = ro.spec.release_env.as_deref() {
        let value = extra.remove(release_var).map(str::to_string).unwrap_or_else(|| release_of(image));
        vars.push(json!({"name": release_var, "value": value}));
    }
    if is_insightpulse_image(image) {
        let rate_limit = extra.remove("INSIGHTPULSE_RATE_LIMIT_PER_MINUTE").unwrap_or("0");
        let db = extra.remove("INSIGHTPULSE_DB").unwrap_or("/tmp/insightpulse.db");
        vars.push(json!({"name": "INSIGHTPULSE_RATE_LIMIT_PER_MINUTE", "value": rate_limit}));
        vars.push(json!({"name": "INSIGHTPULSE_DB", "value": db}));
    }
    for (k, v) in extra {
        vars.push(json!({"name": k, "value": v}));
    }
    vars
}

pub fn deployment(ro: &Rollout, track: &str, image: &str) -> Value {
    let name = format!("{}-{}", target(ro), track);
    let labels = json!({"app": target(ro), "track": track});
    let port = ro.spec.port;
    json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": name, "labels": labels, "ownerReferences": owner(ro)},
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": labels},
            "template": {
                "metadata": {"labels": labels},
                "spec": {"containers": [{
                    "name": "api", "image": image, "imagePullPolicy": "IfNotPresent",
                    "ports": [{"containerPort": port}],
                    "env": container_env(ro, image),
                    "readinessProbe": {"httpGet": {"path": ro.spec.readiness_path, "port": port}, "periodSeconds": 2, "timeoutSeconds": 5, "failureThreshold": 5}
                }]}
            }
        }
    })
}

pub fn service(ro: &Rollout, track: &str) -> Value {
    let port = ro.spec.port;
    json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": format!("{}-{}", target(ro), track), "ownerReferences": owner(ro)},
        "spec": {"selector": {"app": target(ro), "track": track}, "ports": [{"port": port, "targetPort": port}]}
    })
}

pub fn weighted(ro: &Rollout, canary_weight: u8) -> Value {
    let n = target(ro);
    let port = ro.spec.port;
    json!({
        "apiVersion": "traefik.io/v1alpha1", "kind": "TraefikService",
        "metadata": {"name": n, "ownerReferences": owner(ro), "annotations": {OWNER_ANNOTATION: owner_token(ro)}},
        "spec": {"weighted": {"services": [
            {"name": format!("{n}-stable"), "port": port, "weight": 100 - canary_weight as i64},
            {"name": format!("{n}-canary"), "port": port, "weight": canary_weight as i64}
        ]}}
    })
}

pub fn ingress(ro: &Rollout) -> Value {
    let n = target(ro);
    json!({
        "apiVersion": "traefik.io/v1alpha1", "kind": "IngressRoute",
        "metadata": {"name": n, "ownerReferences": owner(ro)},
        "spec": {"entryPoints": ["web"], "routes": [{
            "match": "PathPrefix(`/`)", "kind": "Rule",
            "services": [{"name": n, "kind": "TraefikService"}]
        }]}
    })
}

#[derive(Debug, PartialEq)]
pub enum Verdict {
    Hold(&'static str),
    Advance,
    Promote,
    Rollback,
    Pause,
}

/// 95% Wilson score interval for `errors` out of `n`.
pub fn wilson(errors: u64, n: u64) -> (f64, f64) {
    if n == 0 {
        return (0.0, 1.0);
    }
    let (z, n, p) = (1.959_963_985, n as f64, errors as f64 / n as f64);
    let denom = 1.0 + z * z / n;
    let centre = (p + z * z / (2.0 * n)) / denom;
    let half = z * ((p * (1.0 - p) + z * z / (4.0 * n)) / n).sqrt() / denom;
    ((centre - half).max(0.0), (centre + half).min(1.0))
}

/// Evidence policy (M4): roll back only when the whole 95% interval for the canary's 5xx rate is
/// above the threshold; advance only when it is entirely below (after the step interval); otherwise
/// keep collecting until `deadlineS`, then pause with canary traffic at zero instead of guessing.
pub fn evidence_verdict(ro: &Rollout, step: usize, window: Option<Counts>, elapsed_s: i64) -> Verdict {
    let over_deadline = elapsed_s >= ro.spec.deadline_s as i64;
    let Some(w) = window else {
        return if over_deadline { Verdict::Pause } else { Verdict::Hold("no metrics window") };
    };
    let (lo, hi) = wilson(w.errors, w.requests);
    // Latency is judged relative to stable over the same window: the canary's slow share may exceed
    // stable's by at most 5 points.
    let (slow_lo, slow_hi) = wilson(w.slow, w.requests);
    let (slow_lo, slow_hi) = (slow_lo - w.ref_slow_share(), slow_hi - w.ref_slow_share());
    let tau = ro.spec.metrics.error_rate;
    if w.requests > 0 && (lo > tau || slow_lo > 0.05) {
        return Verdict::Rollback;
    }
    if hi < tau && slow_hi < 0.05 && elapsed_s >= ro.spec.step_interval_s as i64 {
        return if step + 1 >= ro.spec.steps.len() { Verdict::Promote } else { Verdict::Advance };
    }
    if over_deadline { Verdict::Pause } else { Verdict::Hold("interval straddles the threshold") }
}

/// Fixed-threshold policy (M2). No decision until the step has `min_requests` canary requests;
/// roll back as soon as the windowed 5xx rate exceeds the threshold; advance after `step_interval_s`
/// of healthy traffic. A missing or reset counter window never triggers an action.
pub fn verdict(ro: &Rollout, step: usize, window: Option<Counts>, elapsed_s: i64) -> Verdict {
    let Some(w) = window else { return Verdict::Hold("no metrics window") };
    if w.requests < ro.spec.min_requests {
        return Verdict::Hold("insufficient canary requests");
    }
    if w.errors as f64 / w.requests as f64 > ro.spec.metrics.error_rate || w.slow_share() - w.ref_slow_share() > 0.05 {
        return Verdict::Rollback; // more than 5% slower than p95Ms means p95 is above it
    }
    if elapsed_s < ro.spec.step_interval_s as i64 {
        return Verdict::Hold("step interval not elapsed");
    }
    if step + 1 >= ro.spec.steps.len() { Verdict::Promote } else { Verdict::Advance }
}

/// Next status from counters observed at `now` (tests and fresh scrapes).
#[cfg_attr(not(test), allow(dead_code))]
pub fn next_status(ro: &Rollout, now: chrono::DateTime<chrono::Utc>, counts: Option<Counts>) -> RolloutStatus {
    next_status_at(ro, now, counts.map(|c| Sample { counts: c, observed_at: now })).0
}

/// Next status and, when holding, why. A sample older than `maxMetricAgeS` is never acted on.
#[cfg_attr(not(test), allow(dead_code))]
pub fn next_status_at(ro: &Rollout, now: chrono::DateTime<chrono::Utc>, sample: Option<Sample>) -> (RolloutStatus, Option<String>) {
    next_status_with_bound(ro, now, sample, None)
}

/// Next status with optional resolved Traefik histogram bound (ms) recorded in decision evidence
/// whenever the bucket bound snaps upward past `metrics.p95Ms`.
pub fn next_status_with_bound(
    ro: &Rollout,
    now: chrono::DateTime<chrono::Utc>,
    sample: Option<Sample>,
    bound_ms: Option<f64>,
) -> (RolloutStatus, Option<String>) {
    let age = sample.map(|s| (now - s.observed_at).num_seconds());
    let step_start = ro.status.as_ref()
        .filter(|st| st.observed_generation == ro.metadata.generation.unwrap_or(0))
        .and_then(|st| chrono::DateTime::parse_from_rfc3339(&st.step_started_at).ok());
    let predates_step = matches!((sample, step_start), (Some(s), Some(t)) if s.observed_at < t);
    let stale = predates_step || age.is_some_and(|a| a > ro.spec.max_metric_age_s as i64);
    let counts = if stale { None } else { sample.map(|s| s.counts) };
    let active_bound = if stale { None } else { bound_ms };
    let (status, hold) = decide_status(ro, now, counts, active_bound);
    let hold = match (stale && hold.is_some(), predates_step) {
        (true, true) => Some("stale metrics: sample predates the current step".to_string()),
        (true, false) => Some(format!("stale metrics: {}s old", age.unwrap())),
        _ => hold,
    };
    (status, hold)
}

fn decide_status(
    ro: &Rollout,
    now: chrono::DateTime<chrono::Utc>,
    counts: Option<Counts>,
    bound_ms: Option<f64>,
) -> (RolloutStatus, Option<String>) {
    let generation = ro.metadata.generation.unwrap_or(0);
    let at = now.to_rfc3339();
    let prev = ro.status.clone().unwrap_or_default();
    if prev.observed_generation != generation {
        let weight = ro.spec.steps[0];
        return (RolloutStatus {
            phase: "Progressing".into(), step: 0, canary_weight: weight, observed_generation: generation,
            step_started_at: at.clone(), baseline: counts.unwrap_or_default(),
            decisions: vec![Decision {
                at, step: 0, action: "set_weight".into(),
                reason: format!("generation {generation}: start at first step"),
                evidence: json!({"canaryWeight": weight, "stable": release_of(&ro.spec.stable_image),
                                 "canary": release_of(&ro.spec.canary_image), "baselineKnown": counts.is_some()}),
            }],
        }, None);
    }
    if prev.phase != "Progressing" {
        return (prev, None); // RolledBack and Promoted are terminal for this generation
    }
    let window = counts.map(|c| c.since(prev.baseline));
    let started = chrono::DateTime::parse_from_rfc3339(&prev.step_started_at).map(|t| t.with_timezone(&chrono::Utc)).unwrap_or(now);
    let elapsed = (now - started).num_seconds();
    let v = match ro.spec.policy {
        Policy::Fixed => verdict(ro, prev.step, window, elapsed),
        Policy::Evidence => evidence_verdict(ro, prev.step, window, elapsed),
    };
    let interval = window.map(|w| wilson(w.errors, w.requests));
    let mut evidence = json!({"window": window, "elapsedS": elapsed, "errorRateThreshold": ro.spec.metrics.error_rate,
                              "minRequests": ro.spec.min_requests, "policy": ro.spec.policy, "wilson95": interval});
    if let Some(b) = bound_ms.filter(|b| *b > ro.spec.metrics.p95_ms) {
        if let Some(obj) = evidence.as_object_mut() {
            obj.insert("configuredP95Ms".into(), json!(ro.spec.metrics.p95_ms));
            obj.insert("effectiveP95BoundMs".into(), json!(b));
        }
    }
    let mut s = prev.clone();
    let decide = |s: &mut RolloutStatus, action: &str, reason: String| {
        s.decisions.push(Decision { at: at.clone(), step: s.step, action: action.into(), reason, evidence: evidence.clone() });
    };
    let mut hold = None;
    match v {
        Verdict::Hold(reason) => hold = Some(reason.to_string()),
        Verdict::Rollback => {
            let w = window.unwrap();
            s.phase = "RolledBack".into();
            s.canary_weight = 0;
            let bound_note = bound_ms
                .filter(|b| *b > ro.spec.metrics.p95_ms)
                .map(|b| format!(" (measured at {b} ms bucket)"))
                .unwrap_or_default();
            decide(&mut s, "rollback", format!("canary 5xx {}/{} (limit {}), slower than {} ms{} {}/{} vs stable {}/{} (limit +5 points)", w.errors, w.requests, ro.spec.metrics.error_rate, ro.spec.metrics.p95_ms, bound_note, w.slow, w.requests, w.ref_slow, w.ref_requests));
        }
        Verdict::Advance => {
            s.step += 1;
            s.canary_weight = ro.spec.steps[s.step];
            s.step_started_at = at.clone();
            s.baseline = counts.unwrap();
            let reason = format!("healthy for {elapsed}s; canary weight {}", s.canary_weight);
            decide(&mut s, "advance", reason);
        }
        Verdict::Pause => {
            s.phase = "Paused".into();
            s.canary_weight = 0;
            decide(&mut s, "pause", format!("deadline {}s reached without conclusive evidence", ro.spec.deadline_s));
        }
        Verdict::Promote => {
            s.phase = "Promoted".into();
            decide(&mut s, "promote", format!("healthy at final step for {elapsed}s"));
        }
    }
    (s, hold)
}

async fn apply(api: &Api<DynamicObject>, name: &str, body: Value) -> Result<(), Error> {
    let obj: DynamicObject = serde_json::from_value(body).map_err(|e| Error::Invalid(e.to_string()))?;
    api.patch(name, &PatchParams::apply(MANAGER).force(), &Patch::Apply(&obj)).await?;
    Ok(())
}

async fn resolve_owner(rollouts: &Api<Rollout>, existing: Option<&DynamicObject>) -> Result<Option<(String, bool)>, Error> {
    let Some(token) = existing.and_then(|o| o.metadata.annotations.as_ref().and_then(|a| a.get(OWNER_ANNOTATION).cloned())) else {
        return Ok(None);
    };
    let mut it = token.splitn(3, '/');
    let (oname, ouid) = (it.next().unwrap_or(""), it.next().unwrap_or(""));
    let active = rollouts.get_opt(oname).await?.is_some_and(|o| {
        o.uid().as_deref() == Some(ouid) && o.status.as_ref().is_none_or(|st| st.phase == "Progressing")
    });
    Ok(Some((token, active)))
}

async fn mark_blocked(rollouts: &Api<Rollout>, ro: &Rollout, by: &str) -> Result<(), Error> {
    if let Some(st) = blocked_status(ro, by, chrono::Utc::now().to_rfc3339()) {
        rollouts.patch_status(
            &ro.name_any(),
            &PatchParams::apply(MANAGER).force(),
            &Patch::Apply(json!({"apiVersion": Rollout::api_version(&()), "kind": Rollout::kind(&()), "status": st})),
        ).await?;
    }
    Ok(())
}

pub async fn reconcile(ro: Arc<Rollout>, ctx: Arc<Ctx>) -> Result<Action, Error> {
    ro.spec.validate().map_err(Error::Invalid)?;
    let ns = ro.namespace().unwrap_or_else(|| "default".into());
    let client = ctx.client.clone();
    let dep = ApiResource::from_gvk(&GroupVersionKind::gvk("apps", "v1", "Deployment"));
    let svc = ApiResource::from_gvk(&GroupVersionKind::gvk("", "v1", "Service"));
    let deps: Api<DynamicObject> = Api::namespaced_with(client.clone(), &ns, &dep);
    let svcs: Api<DynamicObject> = Api::namespaced_with(client.clone(), &ns, &svc);
    let ts: Api<DynamicObject> = Api::namespaced_with(client.clone(), &ns, &traefik("TraefikService", "traefikservices"));
    let ir: Api<DynamicObject> = Api::namespaced_with(client.clone(), &ns, &traefik("IngressRoute", "ingressroutes"));
    let name = ro.name_any();
    let n = target(&ro);
    let rollouts: Api<Rollout> = Api::namespaced(client.clone(), &ns);

    // Ownership fence on the target: read existing TraefikService (and its resourceVersion).
    let existing_ts = ts.get_opt(&n).await?;
    let owner = resolve_owner(&rollouts, existing_ts.as_ref()).await?;
    let owner_ref = owner.as_ref().map(|(t, a)| (t.as_str(), *a));
    let my_phase = ro.status.as_ref().map(|s| s.phase.clone()).unwrap_or_default();
    match access(&ro, &my_phase, owner_ref) {
        Access::FencedOut(by) => {
            tracing::info!(rollout = %name, %by, "fenced out of target; not writing");
            return Ok(Action::requeue(Duration::from_secs(60)));
        }
        Access::Blocked(by) => {
            mark_blocked(&rollouts, &ro, &by).await?;
            return Ok(Action::requeue(Duration::from_secs(5)));
        }
        Access::Own => {}
    }

    // Leaving Blocked: start this generation from the first step, keeping the blocked record.
    // Preserve `orig_ro` so a 409 conflict while racing to reclaim stays idempotently Blocked.
    let orig_ro = Arc::clone(&ro);
    let ro: Arc<Rollout> = if my_phase == "Blocked" {
        let mut fresh = (*ro).clone();
        fresh.status = None;
        Arc::new(fresh)
    } else {
        ro
    };
    let earlier = if my_phase == "Blocked" { ro_status_decisions(&rollouts, &name).await? } else { vec![] };

    let now = chrono::Utc::now();
    let (sample, bound_ms) = match metrics::scrape(&client).await {
        Ok(text) => {
            let (counts, parsed_bound) = metrics::parse_pair_for_port(&text, &ns, &n, ro.spec.port, ro.spec.metrics.p95_ms);
            match ctx.lagged.push_and_get_with_bound(Sample { counts, observed_at: now }, parsed_bound) {
                Some((s, b)) => (Some(s), b),
                None => (None, None),
            }
        }
        Err(e) => {
            tracing::warn!(error = %e, "metrics scrape failed");
            (None, None)
        }
    };
    let (mut status, hold) = next_status_with_bound(&ro, now, sample, bound_ms);
    if !earlier.is_empty() {
        status.decisions.splice(0..0, earlier);
    }
    if let Some(reason) = hold {
        tracing::info!(rollout = %name, step = status.step, %reason, "hold");
    }

    // Claim or update TraefikService FIRST using optimistic concurrency (create or replace with resourceVersion)
    // so a losing concurrent Rollout cannot overwrite Deployments, Services, or ownership.
    let ts_res = match plan_traefik_write(existing_ts.as_ref(), &ns, weighted(&ro, status.canary_weight))? {
        TraefikWriteOp::Create(obj) => ts.create(&PostParams::default(), &obj).await,
        TraefikWriteOp::Replace(obj) => ts.replace(&n, &PostParams::default(), &obj).await,
    };
    if let Err(err) = ts_res {
        if let kube::Error::Api(ref ae) = err {
            if ae.code == 409 {
                let latest_ts = ts.get_opt(&n).await?;
                let latest_owner = resolve_owner(&rollouts, latest_ts.as_ref()).await?;
                let latest_ref = latest_owner.as_ref().map(|(t, a)| (t.as_str(), *a));
                match classify_conflict(&orig_ro, &my_phase, latest_ref) {
                    ConflictOutcome::Blocked(by) => {
                        tracing::info!(rollout = %name, %by, "lost ownership fence on 409 conflict; transitioning to Blocked");
                        mark_blocked(&rollouts, &orig_ro, &by).await?;
                        return Ok(Action::requeue(Duration::from_secs(5)));
                    }
                    ConflictOutcome::FencedOut(by) => {
                        tracing::info!(rollout = %name, %by, "fenced out on 409 conflict");
                        return Ok(Action::requeue(Duration::from_secs(60)));
                    }
                    ConflictOutcome::ContendedRetry => {
                        tracing::info!(rollout = %name, "resourceVersion conflict on TraefikService; retrying");
                        return Ok(Action::requeue(Duration::from_secs(1)));
                    }
                }
            }
        }
        return Err(Error::Kube(err));
    }

    for (track, image) in [("stable", &ro.spec.stable_image), ("canary", &ro.spec.canary_image)] {
        apply(&deps, &format!("{n}-{track}"), deployment(&ro, track, image)).await?;
        apply(&svcs, &format!("{n}-{track}"), service(&ro, track)).await?;
    }
    apply(&ir, &n, ingress(&ro)).await?;

    if ro.status.as_ref() != Some(&status) {
        rollouts.patch_status(&name, &PatchParams::apply(MANAGER).force(),
            &Patch::Apply(json!({"apiVersion": Rollout::api_version(&()), "kind": Rollout::kind(&()), "status": status})))
            .await?;
    }
    let every = if status.phase == "Progressing" { 5 } else { 60 };
    Ok(Action::requeue(Duration::from_secs(every)))
}

async fn ro_status_decisions(api: &Api<Rollout>, name: &str) -> Result<Vec<Decision>, Error> {
    Ok(api.get(name).await?.status.map(|s| s.decisions).unwrap_or_default())
}

pub fn error_policy(_ro: Arc<Rollout>, err: &Error, _ctx: Arc<Ctx>) -> Action {
    tracing::warn!(%err, "reconcile failed");
    Action::requeue(Duration::from_secs(5))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crd::{MetricThresholds, Policy, RolloutSpec};
    use chrono::{Duration as D, TimeZone, Utc};

    fn ro(generation: i64, status: Option<RolloutStatus>) -> Rollout {
        let mut r = Rollout::new("ip", RolloutSpec {
            stable_image: "insightpulse:r001".into(), canary_image: "insightpulse:r002".into(),
            steps: vec![5, 25, 50, 100], metrics: MetricThresholds { error_rate: 0.05, p95_ms: 500.0 },
            policy: Policy::Fixed, deadline_s: 600, step_interval_s: 30, min_requests: 20, max_metric_age_s: 15, target: None,
            port: 8000, readiness_path: "/ready".into(), release_env: Some("INSIGHTPULSE_RELEASE_ID".into()), env: BTreeMap::new(),
        });
        r.metadata.generation = Some(generation);
        r.status = status;
        r
    }
    fn t(s: i64) -> chrono::DateTime<Utc> { Utc.with_ymd_and_hms(2026, 12, 10, 0, 0, 0).unwrap() + D::seconds(s) }
    fn c(requests: u64, errors: u64) -> Option<Counts> { Some(Counts { requests, errors, slow: 0, ..Default::default() }) }

    #[test]
    fn new_rollout_starts_at_first_step_with_baseline() {
        let s = next_status(&ro(1, None), t(0), c(7, 1));
        assert_eq!((s.step, s.canary_weight, s.phase.as_str()), (0, 5, "Progressing"));
        assert_eq!(s.baseline, Counts { requests: 7, errors: 1, slow: 0, ..Default::default() });
        assert_eq!(s.decisions.len(), 1);
    }

    #[test]
    fn holds_without_enough_requests_or_metrics_and_appends_nothing() {
        let s0 = next_status(&ro(1, None), t(0), c(0, 0));
        assert_eq!(next_status(&ro(1, Some(s0.clone())), t(100), c(19, 19)), s0);
        assert_eq!(next_status(&ro(1, Some(s0.clone())), t(100), None), s0);
    }

    #[test]
    fn rolls_back_on_error_rate_with_evidence() {
        let s0 = next_status(&ro(1, None), t(0), c(100, 0));
        let s = next_status(&ro(1, Some(s0)), t(10), c(125, 5));
        assert_eq!((s.phase.as_str(), s.canary_weight), ("RolledBack", 0));
        let d = s.decisions.last().unwrap();
        assert_eq!(d.action, "rollback");
        assert_eq!(d.evidence["window"]["requests"], 25);
        let again = next_status(&ro(1, Some(s.clone())), t(20), c(200, 0));
        assert_eq!(again, s, "rollback is terminal for this generation");
    }

    #[test]
    fn advances_after_interval_then_promotes() {
        let mut s = next_status(&ro(1, None), t(0), c(0, 0));
        s = next_status(&ro(1, Some(s)), t(10), c(30, 0));
        assert_eq!(s.step, 0, "interval not elapsed");
        s = next_status(&ro(1, Some(s)), t(31), c(40, 1));
        assert_eq!((s.step, s.canary_weight), (1, 25));
        assert_eq!(s.baseline, Counts { requests: 40, errors: 1, slow: 0, ..Default::default() });
        for (i, now) in [(2, 62), (3, 93)] {
            s = next_status(&ro(1, Some(s)), t(now), c(40 + 30 * (i as u64 - 1), 1));
            assert_eq!(s.step, i);
        }
        s = next_status(&ro(1, Some(s)), t(124), c(200, 1));
        assert_eq!((s.phase.as_str(), s.canary_weight), ("Promoted", 100));
    }

    fn evidence(mut r: Rollout) -> Rollout { r.spec.policy = Policy::Evidence; r.spec.deadline_s = 120; r }

    fn with_uid(mut r: Rollout, uid: &str) -> Rollout { r.metadata.uid = Some(uid.into()); r }

    #[test]
    fn ownership_fence() {
        let me = with_uid(ro(2, None), "u-me");
        assert_eq!(access(&me, "", None), Access::Own);
        assert_eq!(access(&me, "Progressing", Some(("ip/u-me/2", true))), Access::Own);
        assert!(matches!(access(&me, "Progressing", Some(("ip/u-me/3", true))), Access::FencedOut(_)), "newer generation of us");
        assert!(matches!(access(&me, "", Some(("other/u-x/1", true))), Access::Blocked(_)), "another rollout is mid-rollout");
        assert_eq!(access(&me, "Blocked", Some(("other/u-x/1", false))), Access::Own, "owner finished: take over");
        assert!(matches!(access(&me, "RolledBack", Some(("other/u-x/1", false))), Access::FencedOut(_)), "finished rollouts never take a target back");
        assert_eq!(weighted(&me, 5)["metadata"]["annotations"][OWNER_ANNOTATION], "ip/u-me/2");
    }

    #[test]
    fn optimistic_fence_plans_create_or_cas_replace_and_handles_conflict_to_blocked() {
        let me = with_uid(ro(1, None), "u-b");
        let body = weighted(&me, 5);

        // Absent resource -> Create
        let op_create = plan_traefik_write(None, "default", body.clone()).unwrap();
        assert!(matches!(op_create, TraefikWriteOp::Create(_)));

        // Existing resource with resourceVersion -> Replace preserving rv
        let mut existing: DynamicObject = serde_json::from_value(body.clone()).unwrap();
        existing.metadata.resource_version = Some("42".into());
        let op_replace = plan_traefik_write(Some(&existing), "default", body.clone()).unwrap();
        match op_replace {
            TraefikWriteOp::Replace(obj) => {
                assert_eq!(obj.metadata.resource_version.as_deref(), Some("42"));
                assert_eq!(obj.metadata.namespace.as_deref(), Some("default"));
            }
            TraefikWriteOp::Create(_) => panic!("expected Replace"),
        }

        // Existing resource missing resourceVersion -> refused
        let mut missing_rv: DynamicObject = serde_json::from_value(body).unwrap();
        missing_rv.metadata.resource_version = None;
        assert!(plan_traefik_write(Some(&missing_rv), "default", weighted(&me, 5)).is_err());

        // 409 Conflict transitions loser to Blocked (when winner is active), FencedOut (when stale/newer), or ContendedRetry
        assert_eq!(classify_conflict(&me, "", Some(("winner/u-a/1", true))), ConflictOutcome::Blocked("winner/u-a/1".into()));
        assert_eq!(classify_conflict(&me, "Promoted", Some(("winner/u-a/1", false))), ConflictOutcome::FencedOut("winner/u-a/1".into()));
        assert_eq!(classify_conflict(&me, "", Some(("ip/u-b/2", true))), ConflictOutcome::FencedOut("ip/u-b/2".into()));
        assert_eq!(classify_conflict(&me, "", None), ConflictOutcome::ContendedRetry);

        // blocked_status sets Blocked phase and decision once, then is idempotent
        let st = blocked_status(&me, "winner/u-a/1", "2026-12-16T00:00:00Z".into()).unwrap();
        assert_eq!(st.phase, "Blocked");
        assert_eq!(st.decisions.last().unwrap().action, "blocked");
        assert_eq!(st.decisions.last().unwrap().evidence["owner"], "winner/u-a/1");
        let already_blocked = ro(1, Some(st));
        assert_eq!(blocked_status(&already_blocked, "winner/u-a/1", "2026-12-16T00:00:05Z".into()), None);
    }

    #[test]
    fn records_effective_p95_bound_when_threshold_snaps_upward() {
        let s0 = next_status(&ro(1, None), t(0), c(0, 0));
        let slow = Sample { counts: Counts { requests: 40, errors: 0, slow: 10, ..Default::default() }, observed_at: t(20) };
        let (rb, _) = next_status_with_bound(&ro(1, Some(s0)), t(20), Some(slow), Some(1200.0));
        assert_eq!(rb.phase, "RolledBack");
        let ev = &rb.decisions.last().unwrap().evidence;
        assert_eq!(ev["configuredP95Ms"], 500.0);
        assert_eq!(ev["effectiveP95BoundMs"], 1200.0);
        assert!(rb.decisions.last().unwrap().reason.contains("1200 ms bucket"));
    }

    #[test]
    fn latency_rollback_in_both_policies() {
        let s0 = next_status(&ro(1, None), t(0), c(0, 0));
        let slow = Some(Counts { requests: 40, errors: 0, slow: 10, ..Default::default() });
        assert_eq!(next_status(&ro(1, Some(s0)), t(20), slow).phase, "RolledBack");
        let e0 = next_status(&evidence(ro(1, None)), t(0), c(0, 0));
        assert_eq!(next_status(&evidence(ro(1, Some(e0.clone()))), t(20), slow).phase, "RolledBack");
        let few_slow = Some(Counts { requests: 80, errors: 0, slow: 3, ..Default::default() });
        let held = next_status(&evidence(ro(1, Some(e0))), t(40), few_slow);
        assert_eq!(held.step, 0, "3/80 slow: interval straddles 5%, so no advance");
    }

    #[test]
    fn host_wide_slowdown_is_not_blamed_on_the_canary() {
        let both_slow = Some(Counts { requests: 40, errors: 0, slow: 10, ref_requests: 400, ref_slow: 120 });
        let s0 = next_status(&ro(1, None), t(0), c(0, 0));
        assert_eq!(next_status(&ro(1, Some(s0.clone())), t(20), both_slow).phase, "Progressing", "fixed: 25% vs stable 30%");
        let e0 = next_status(&evidence(ro(1, None)), t(0), c(0, 0));
        assert_eq!(next_status(&evidence(ro(1, Some(e0.clone()))), t(20), both_slow).phase, "Progressing", "evidence");
        let canary_only = Some(Counts { requests: 40, errors: 0, slow: 20, ref_requests: 400, ref_slow: 8 });
        assert_eq!(next_status(&ro(1, Some(s0)), t(20), canary_only).phase, "RolledBack");
        assert_eq!(next_status(&evidence(ro(1, Some(e0))), t(20), canary_only).phase, "RolledBack");
    }

    #[test]
    fn sample_from_before_the_current_step_is_ignored() {
        let mut s0 = next_status(&ro(1, None), t(0), c(0, 0));
        s0 = next_status(&ro(1, Some(s0)), t(31), c(40, 0));
        assert_eq!(s0.step, 1);
        let old = Sample { counts: Counts { requests: 100, errors: 100, slow: 0, ..Default::default() }, observed_at: t(30) };
        let (s, hold) = next_status_at(&ro(1, Some(s0.clone())), t(35), Some(old));
        assert_eq!(s, s0);
        assert_eq!(hold.as_deref(), Some("stale metrics: sample predates the current step"));
    }

    #[test]
    fn wilson_interval() {
        let (lo, hi) = wilson(0, 73);
        assert!(lo == 0.0 && hi < 0.05 && hi > 0.04, "{hi}");
        let (lo, _) = wilson(6, 20);
        assert!(lo > 0.05 && lo < 0.15, "{lo}");
        assert_eq!(wilson(0, 0), (0.0, 1.0));
    }

    #[test]
    fn evidence_policy_waits_where_fixed_rolls_back() {
        let fixed0 = next_status(&ro(1, None), t(0), c(0, 0));
        assert_eq!(next_status(&ro(1, Some(fixed0)), t(40), c(20, 2)).phase, "RolledBack");
        let ev0 = next_status(&evidence(ro(1, None)), t(0), c(0, 0));
        let held = next_status(&evidence(ro(1, Some(ev0.clone()))), t(40), c(20, 2));
        assert_eq!((held.phase.as_str(), held.decisions.len()), ("Progressing", 1));
        assert_eq!(next_status(&evidence(ro(1, Some(ev0))), t(40), c(20, 8)).phase, "RolledBack");
    }

    #[test]
    fn evidence_policy_advances_only_on_conclusive_health_and_pauses_at_deadline() {
        let ev0 = next_status(&evidence(ro(1, None)), t(0), c(0, 0));
        assert_eq!(next_status(&evidence(ro(1, Some(ev0.clone()))), t(40), c(30, 0)).step, 0, "30 clean requests is not enough");
        assert_eq!(next_status(&evidence(ro(1, Some(ev0.clone()))), t(40), c(80, 0)).step, 1);
        let paused = next_status(&evidence(ro(1, Some(ev0))), t(121), c(30, 0));
        assert_eq!((paused.phase.as_str(), paused.canary_weight), ("Paused", 0));
        assert_eq!(paused.decisions.last().unwrap().action, "pause");
    }

    #[test]
    fn stale_metrics_never_trigger_an_action() {
        let s0 = next_status(&ro(1, None), t(0), c(0, 0));
        let old = Sample { counts: Counts { requests: 100, errors: 100, slow: 0, ..Default::default() }, observed_at: t(40) };
        let (s, hold) = next_status_at(&ro(1, Some(s0.clone())), t(60), Some(old));
        assert_eq!(s, s0);
        assert_eq!(hold.as_deref(), Some("stale metrics: 20s old"));
        let fresh = Sample { observed_at: t(50), ..old };
        assert_eq!(next_status_at(&ro(1, Some(s0)), t(60), Some(fresh)).0.phase, "RolledBack");
    }

    #[test]
    fn restart_resumes_from_status_without_repeating_a_step() {
        let mut s = next_status(&ro(1, None), t(0), c(0, 0));
        s = next_status(&ro(1, Some(s)), t(31), c(40, 0));
        assert_eq!(s.step, 1);
        let resumed = next_status(&ro(1, Some(s.clone())), t(35), c(45, 0));
        assert_eq!(resumed, s);
        let advanced = next_status(&ro(1, Some(s)), t(62), c(80, 0));
        assert_eq!((advanced.step, advanced.decisions.len()), (2, 3));
    }

    #[test]
    fn counter_reset_counts_from_the_reset() {
        let s0 = next_status(&ro(1, None), t(0), c(500, 0));
        assert_eq!(next_status(&ro(1, Some(s0.clone())), t(100), c(10, 10)), s0, "10 requests since reset: hold");
        let s = next_status(&ro(1, Some(s0)), t(100), c(30, 6));
        assert_eq!(s.phase, "RolledBack", "30 requests since reset at 20% errors");
    }

    #[test]
    fn spec_change_restarts_at_first_step() {
        let mut prev = next_status(&ro(1, None), t(0), c(0, 0));
        prev.step = 2;
        prev.canary_weight = 50;
        let s = next_status(&ro(2, Some(prev)), t(5), c(9, 0));
        assert_eq!((s.step, s.canary_weight, s.decisions.len()), (0, 5, 1));
    }

    #[test]
    fn traefik_weights_sum_to_100() {
        let w = weighted(&ro(1, None), 5);
        let services = w["spec"]["weighted"]["services"].as_array().unwrap();
        assert_eq!(services[0]["weight"], 95);
        assert_eq!(services[1]["weight"], 5);
        assert_eq!(services[0]["port"], 8000);
    }

    #[test]
    fn deployment_sets_release_from_image_tag_and_decouples_generic_images() {
        let d = deployment(&ro(1, None), "canary", "insightpulse:r002");
        let env = d["spec"]["template"]["spec"]["containers"][0]["env"].as_array().unwrap();
        assert_eq!(env[0]["name"], "INSIGHTPULSE_RELEASE_ID");
        assert_eq!(env[0]["value"], "r002");
        assert!(env.iter().any(|e| e["name"] == "INSIGHTPULSE_DB"));

        let mut custom = ro(1, None);
        custom.spec.port = 9090;
        custom.spec.readiness_path = "/healthz".into();
        custom.spec.release_env = Some("APP_VERSION".into());
        custom.spec.env.insert("LOG_LEVEL".into(), "info".into());
        let gd = deployment(&custom, "canary", "ghcr.io/example/orders:v2.4");
        let c = &gd["spec"]["template"]["spec"]["containers"][0];
        assert_eq!(c["ports"][0]["containerPort"], 9090);
        assert_eq!(c["readinessProbe"]["httpGet"]["path"], "/healthz");
        assert_eq!(c["readinessProbe"]["httpGet"]["port"], 9090);
        let genv = c["env"].as_array().unwrap();
        assert_eq!(genv.len(), 2);
        assert_eq!(genv[0], json!({"name": "APP_VERSION", "value": "v2.4"}));
        assert_eq!(genv[1], json!({"name": "LOG_LEVEL", "value": "info"}));
        assert!(!genv.iter().any(|e| e["name"] == "INSIGHTPULSE_DB"));

        let gs = service(&custom, "canary");
        assert_eq!(gs["spec"]["ports"][0]["port"], 9090);
        assert_eq!(gs["spec"]["ports"][0]["targetPort"], 9090);
        let gw = weighted(&custom, 25);
        assert_eq!(gw["spec"]["weighted"]["services"][1]["port"], 9090);
    }

    #[test]
    fn detects_insightpulse_images_across_registries_ports_and_digests() {
        let has_ip_db = |img: &str| {
            let d = deployment(&ro(1, None), "canary", img);
            d["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["name"] == "INSIGHTPULSE_DB")
        };
        assert!(has_ip_db("localhost:5000/insightpulse"));
        assert!(has_ip_db("ghcr.io/me/insightpulse:r002"));
        assert!(has_ip_db("insightpulse@sha256:abcdef"));
        assert!(!has_ip_db("localhost:5000/orders:v1"));
    }

    #[test]
    fn conflict_on_previously_blocked_rollout_stays_idempotent_without_wiping_decisions() {
        let orig_blocked = with_uid(
            ro(1, Some(RolloutStatus {
                phase: "Blocked".into(),
                step: 0,
                canary_weight: 0,
                observed_generation: 1,
                step_started_at: String::new(),
                baseline: Counts::default(),
                decisions: vec![Decision {
                    at: "2026-12-16T00:00:00Z".into(),
                    step: 0,
                    action: "blocked".into(),
                    reason: "target ip is mid-rollout under a/u-a/1".into(),
                    evidence: json!({"owner": "a/u-a/1"}),
                }],
            })),
            "u-b",
        );
        // Simulate pre-reset `orig_ro` handling when a Blocked rollout tries to reclaim and hits 409
        assert_eq!(
            classify_conflict(&orig_blocked, "Blocked", Some(("c/u-c/1", true))),
            ConflictOutcome::Blocked("c/u-c/1".into())
        );
        // `blocked_status(&orig_blocked, ...)` returns None so earlier decisions aren't wiped or duplicated
        assert_eq!(
            blocked_status(&orig_blocked, "c/u-c/1", "2026-12-16T00:00:05Z".into()),
            None
        );
        assert_eq!(orig_blocked.status.as_ref().unwrap().decisions.len(), 1);
    }
}
