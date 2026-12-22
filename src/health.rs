//! HTTP probes for process liveness and cached readiness from injected checks.

use std::{future::Future, time::Duration};

use axum::{
    Router,
    extract::State,
    http::{StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use futures::future::{BoxFuture, join_all};
use tokio::{
    sync::watch,
    time::{self, Instant, MissedTickBehavior},
};
use tracing::{info, warn};

#[cfg(test)]
mod tests;

const CHECK_INTERVAL: Duration = Duration::from_secs(10);
const CHECK_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_AGE: Duration = Duration::from_secs(30);

pub(crate) struct Check {
    name: &'static str,
    run: Box<dyn Fn(Duration) -> BoxFuture<'static, bool> + Send + Sync>,
}

impl Check {
    /// Passes the check budget to the callback so clients that do blocking
    /// work can also enforce a deadline in their own I/O.
    pub(crate) fn new<F, Fut>(name: &'static str, run: F) -> Self
    where
        F: Fn(Duration) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = bool> + Send + 'static,
    {
        Self {
            name,
            run: Box::new(move |budget| Box::pin(run(budget))),
        }
    }

    pub(crate) async fn passes(&self) -> bool {
        time::timeout(CHECK_TIMEOUT, (self.run)(CHECK_TIMEOUT))
            .await
            .unwrap_or(false)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Requirement {
    Any,
    All,
}

impl Requirement {
    fn is_met(self, total: usize, failed: usize) -> bool {
        match self {
            Self::Any => failed < total,
            Self::All => failed == 0,
        }
    }
}

#[derive(Clone)]
enum Readiness {
    Static(bool),
    Checking(watch::Receiver<Option<Instant>>),
}

impl Readiness {
    fn is_ready(&self) -> bool {
        match self {
            Self::Static(ready) => *ready,
            Self::Checking(last_success) => last_success
                .borrow()
                .is_some_and(|checked| checked.elapsed() < MAX_AGE),
        }
    }
}

pub(crate) fn router(requirement: Requirement, checks: Vec<Check>) -> Router {
    let readiness = if checks.is_empty() {
        Readiness::Static(requirement.is_met(0, 0))
    } else {
        let (sender, receiver) = watch::channel(None);
        tokio::spawn(monitor(requirement, checks, sender, CHECK_INTERVAL));
        Readiness::Checking(receiver)
    };
    probe_routes(readiness)
}

fn probe_routes(readiness: Readiness) -> Router {
    Router::new()
        .route("/healthz", get(|| async { response(true) }))
        .route(
            "/readyz",
            get(|State(readiness): State<Readiness>| async move {
                response(readiness.is_ready())
            }),
        )
        .with_state(readiness)
}

fn response(healthy: bool) -> impl IntoResponse {
    let status = if healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, [(header::CACHE_CONTROL, "no-store")])
}

async fn monitor(
    requirement: Requirement, checks: Vec<Check>,
    sender: watch::Sender<Option<Instant>>, interval: Duration,
) {
    let mut interval = time::interval(interval);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut previous = None;

    loop {
        tokio::select! {
            _ = sender.closed() => return,
            _ = interval.tick() => {}
        }
        let pending = checks
            .iter()
            .map(|check| async { (check.name, check.passes().await) });
        let results = tokio::select! {
            _ = sender.closed() => return,
            results = join_all(pending) => results,
        };
        let failed: Vec<_> = results
            .into_iter()
            .filter_map(|(name, passed)| (!passed).then_some(name))
            .collect();
        let ready = requirement.is_met(checks.len(), failed.len());
        sender.send_replace(ready.then(Instant::now));
        if previous.as_ref() != Some(&failed) {
            if failed.is_empty() {
                info!("all readiness checks passed");
            } else if ready {
                info!(
                    ready,
                    ?failed,
                    "readiness policy met with some failing checks"
                );
            } else {
                warn!(ready, ?failed, "readiness policy not met");
            }
            previous = Some(failed);
        }
    }
}
