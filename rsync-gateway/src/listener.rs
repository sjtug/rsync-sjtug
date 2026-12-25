use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use eyre::{Report, Result, bail};
use futures::TryStreamExt;
use futures::future::BoxFuture;
use scopeguard::defer;
use serde::Deserialize;
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::sync::RwLock;
use tokio::time::sleep;
use tracing::{debug, error, warn};

use rsync_core::utils::AbortJoinHandle;

const RESTART_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Deserialize)]
pub struct RevisionsChangeEvent {
    #[allow(dead_code)]
    pub revision: i32,
    pub repository: String,
}

pub type RevisionsChangeCallback =
    Box<dyn (Fn(RevisionsChangeEvent) -> BoxFuture<'static, Result<()>>) + Send + Sync>;

#[derive(Clone, Default)]
pub struct RevisionsChangeListener(Arc<RevisionsChangeListenerInner>);

impl RevisionsChangeListener {
    pub fn spawn(&self, pool: &PgPool) -> AbortJoinHandle<()> {
        let inner = self.0.clone();
        let pool = pool.clone();
        AbortJoinHandle::new(tokio::spawn(async move {
            loop {
                if let Err(e) = inner.listen_task(&pool).await {
                    // Revisions are also polled, so updates are only delayed.
                    error!("listen task crashed: {}, restarting", e);
                    sleep(RESTART_INTERVAL).await;
                }
            }
        }))
    }
}

impl Deref for RevisionsChangeListener {
    type Target = RevisionsChangeListenerInner;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Default)]
pub struct RevisionsChangeListenerInner {
    callback_map: RwLock<BTreeMap<String, RevisionsChangeCallback>>,
    started: AtomicBool,
}

impl RevisionsChangeListenerInner {
    pub async fn register(
        &self,
        repository: &str,
        callback: RevisionsChangeCallback,
    ) -> Result<()> {
        self.callback_map
            .write()
            .await
            .insert(repository.to_string(), callback);
        Ok(())
    }
    pub async fn listen_task(&self, pool: &PgPool) -> Result<()> {
        if self
            .started
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |_x| Some(true))
            .unwrap()
        {
            bail!("listener already started")
        }
        defer! {
            // Restore to false if we exit due to an error, so we can restart.
            self.started.store(false, Ordering::SeqCst);
        }

        let mut conn = PgListener::connect_with(pool).await?;
        conn.listen("revisions_change").await?;
        let stream = conn.into_stream();
        #[allow(clippy::significant_drop_tightening)] // false positive
        stream
            .map_err(Report::from)
            .try_for_each_concurrent(None, |notification| async move {
                let payload = notification.payload();
                debug!(%payload, "received notification");
                let ev: RevisionsChangeEvent = match serde_json::from_str(payload) {
                    Ok(ev) => ev,
                    Err(e) => {
                        // For example, the repository is null if it has just been deleted.
                        warn!(%payload, %e, "ignored malformed notification");
                        return Ok(());
                    }
                };

                let callback_map = self.callback_map.read().await;
                if let Some(callback) = callback_map.get(&ev.repository) {
                    callback(ev).await?;
                }
                Ok(())
            })
            .await?;
        Ok(())
    }
}
