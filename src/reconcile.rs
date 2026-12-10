//! M1 reconcile: own the stable and canary Deployments/Services and the Traefik weights, and move
//! the canary to the current step's weight. Advancing and rollback on metrics come in M2.
use crate::crd::{release_of, Decision, Rollout, RolloutStatus};
use kube::api::{Api, ApiResource, DynamicObject, GroupVersionKind, Patch, PatchParams};
use kube::runtime::controller::Action;
use kube::{Client, Resource, ResourceExt};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

pub const MANAGER: &str = "canary-operator";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("kube: {0}")]
    Kube(#[from] kube::Error),
    #[error("invalid rollout: {0}")]
    Invalid(String),
}

pub struct Ctx {
    pub client: Client,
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

pub fn deployment(ro: &Rollout, track: &str, image: &str) -> Value {
    let name = format!("{}-{}", ro.name_any(), track);
    let labels = json!({"app": ro.name_any(), "track": track});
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
                    "ports": [{"containerPort": 8000}],
                    "env": [
                        {"name": "INSIGHTPULSE_RELEASE_ID", "value": release_of(image)},
                        {"name": "INSIGHTPULSE_RATE_LIMIT_PER_MINUTE", "value": "0"},
                        {"name": "INSIGHTPULSE_DB", "value": "/tmp/insightpulse.db"}
                    ],
                    "readinessProbe": {"httpGet": {"path": "/ready", "port": 8000}, "periodSeconds": 2, "timeoutSeconds": 5, "failureThreshold": 5}
                }]}
            }
        }
    })
}

pub fn service(ro: &Rollout, track: &str) -> Value {
    json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": format!("{}-{}", ro.name_any(), track), "ownerReferences": owner(ro)},
        "spec": {"selector": {"app": ro.name_any(), "track": track}, "ports": [{"port": 8000, "targetPort": 8000}]}
    })
}

pub fn weighted(ro: &Rollout, canary_weight: u8) -> Value {
    let n = ro.name_any();
    json!({
        "apiVersion": "traefik.io/v1alpha1", "kind": "TraefikService",
        "metadata": {"name": n, "ownerReferences": owner(ro)},
        "spec": {"weighted": {"services": [
            {"name": format!("{n}-stable"), "port": 8000, "weight": 100 - canary_weight as i64},
            {"name": format!("{n}-canary"), "port": 8000, "weight": canary_weight as i64}
        ]}}
    })
}

pub fn ingress(ro: &Rollout) -> Value {
    let n = ro.name_any();
    json!({
        "apiVersion": "traefik.io/v1alpha1", "kind": "IngressRoute",
        "metadata": {"name": n, "ownerReferences": owner(ro)},
        "spec": {"entryPoints": ["web"], "routes": [{
            "match": "PathPrefix(`/`)", "kind": "Rule",
            "services": [{"name": n, "kind": "TraefikService"}]
        }]}
    })
}

/// The status M1 converges to: hold at the current step (initially the first) with its weight.
pub fn desired_status(ro: &Rollout, now: &str) -> RolloutStatus {
    let generation = ro.metadata.generation.unwrap_or(0);
    let prev = ro.status.clone().unwrap_or_default();
    let restarted = prev.observed_generation != generation;
    let step = if restarted { 0 } else { prev.step.min(ro.spec.steps.len() - 1) };
    let weight = ro.spec.steps[step];
    let mut decisions = if restarted { Vec::new() } else { prev.decisions.clone() };
    if restarted || prev.canary_weight != weight {
        decisions.push(Decision {
            at: now.to_string(),
            step,
            action: "set_weight".into(),
            reason: if restarted { format!("generation {generation}: start at first step") } else { "converge".into() },
            evidence: json!({"canaryWeight": weight, "stable": release_of(&ro.spec.stable_image),
                             "canary": release_of(&ro.spec.canary_image)}),
        });
    }
    RolloutStatus { phase: "Progressing".into(), step, canary_weight: weight, observed_generation: generation, decisions }
}

async fn apply(api: &Api<DynamicObject>, name: &str, body: Value) -> Result<(), Error> {
    let obj: DynamicObject = serde_json::from_value(body).map_err(|e| Error::Invalid(e.to_string()))?;
    api.patch(name, &PatchParams::apply(MANAGER).force(), &Patch::Apply(&obj)).await?;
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
    let n = ro.name_any();

    let status = desired_status(&ro, &chrono::Utc::now().to_rfc3339());
    for (track, image) in [("stable", &ro.spec.stable_image), ("canary", &ro.spec.canary_image)] {
        apply(&deps, &format!("{n}-{track}"), deployment(&ro, track, image)).await?;
        apply(&svcs, &format!("{n}-{track}"), service(&ro, track)).await?;
    }
    apply(&ts, &n, weighted(&ro, status.canary_weight)).await?;
    apply(&ir, &n, ingress(&ro)).await?;

    if ro.status.as_ref() != Some(&status) {
        let api: Api<Rollout> = Api::namespaced(client, &ns);
        api.patch_status(&n, &PatchParams::apply(MANAGER).force(),
            &Patch::Apply(json!({"apiVersion": Rollout::api_version(&()), "kind": Rollout::kind(&()), "status": status})))
            .await?;
    }
    Ok(Action::requeue(Duration::from_secs(30)))
}

pub fn error_policy(_ro: Arc<Rollout>, err: &Error, _ctx: Arc<Ctx>) -> Action {
    tracing::warn!(%err, "reconcile failed");
    Action::requeue(Duration::from_secs(5))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crd::{MetricThresholds, Policy, RolloutSpec};

    fn ro(generation: i64, status: Option<RolloutStatus>) -> Rollout {
        let mut r = Rollout::new("ip", RolloutSpec {
            stable_image: "insightpulse:r001".into(), canary_image: "insightpulse:r002".into(),
            steps: vec![5, 25, 50, 100], metrics: MetricThresholds { error_rate: 0.05, p95_ms: 500.0 },
            policy: Policy::Fixed, deadline_s: 600,
        });
        r.metadata.generation = Some(generation);
        r.status = status;
        r
    }

    #[test]
    fn new_rollout_starts_at_first_step_with_one_decision() {
        let s = desired_status(&ro(1, None), "t0");
        assert_eq!((s.step, s.canary_weight, s.observed_generation), (0, 5, 1));
        assert_eq!(s.decisions.len(), 1);
        assert_eq!(s.decisions[0].action, "set_weight");
    }

    #[test]
    fn converged_status_is_stable_across_reconciles() {
        let first = desired_status(&ro(1, None), "t0");
        let again = desired_status(&ro(1, Some(first.clone())), "t1");
        assert_eq!(first, again, "a second reconcile must not append decisions");
    }

    #[test]
    fn spec_change_restarts_at_first_step() {
        let mut prev = desired_status(&ro(1, None), "t0");
        prev.step = 2;
        prev.canary_weight = 50;
        let s = desired_status(&ro(2, Some(prev)), "t1");
        assert_eq!((s.step, s.canary_weight, s.decisions.len()), (0, 5, 1));
    }

    #[test]
    fn traefik_weights_sum_to_100() {
        let w = weighted(&ro(1, None), 5);
        let services = w["spec"]["weighted"]["services"].as_array().unwrap();
        assert_eq!(services[0]["weight"], 95);
        assert_eq!(services[1]["weight"], 5);
        assert_eq!(services[1]["name"], "ip-canary");
    }

    #[test]
    fn deployment_sets_release_from_image_tag() {
        let d = deployment(&ro(1, None), "canary", "insightpulse:r002");
        assert_eq!(d["spec"]["template"]["spec"]["containers"][0]["env"][0]["value"], "r002");
    }
}
