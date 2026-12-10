mod crd;
mod metrics;
mod reconcile;

use crd::Rollout;
use futures::StreamExt;
use kube::runtime::{watcher, Controller};
use kube::{Api, Client, CustomResourceExt};
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::env::args().nth(1).as_deref() == Some("crd") {
        print!("{}", serde_json::to_string_pretty(&Rollout::crd())?);
        return Ok(());
    }
    tracing_subscriber::fmt().with_env_filter(
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into())).init();
    let client = Client::try_default().await?;
    let rollouts: Api<Rollout> = Api::all(client.clone());
    tracing::info!("canary-operator watching Rollouts");
    Controller::new(rollouts, watcher::Config::default())
        .shutdown_on_signal()
        .run(reconcile::reconcile, reconcile::error_policy, Arc::new(reconcile::Ctx { client, lagged: metrics::Lagged::from_env() }))
        .for_each(|res| async move {
            match res {
                Ok((obj, _)) => tracing::info!(rollout = %obj.name, "reconciled"),
                Err(e) => tracing::warn!(error = %e, "reconcile error"),
            }
        })
        .await;
    Ok(())
}
