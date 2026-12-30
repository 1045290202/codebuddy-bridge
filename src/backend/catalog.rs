//! Live model catalog backing `GET /v1/models` and the default model choice.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use crate::backend::router::CodeBuddyRouter;
use crate::error::BridgeError;
use crate::upstream::acp::{AcpClient, AvailableModels};

const LIVE_MODELS_TTL: Duration = Duration::from_secs(600);
const LIVE_MODELS_FAILURE_TTL: Duration = Duration::from_secs(30);

/// A model advertised by `GET /v1/models`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelInfo {
    /// Model identifier accepted by `/v1/chat/completions`.
    pub id: String,
    /// Optional human-readable name from CodeBuddy's catalog.
    pub name: Option<String>,
}

/// Live catalog of models reported by CodeBuddy's `session/new` response.
pub struct ModelCatalog {
    source: CatalogSource,
    cwd: Option<String>,
    cache: Mutex<Option<CachedCatalog>>,
}

enum CatalogSource {
    Single(Arc<AcpClient>),
    Router(Arc<CodeBuddyRouter>),
}

struct CachedCatalog {
    expires_at: Instant,
    snapshot: CatalogSnapshot,
}

#[derive(Clone)]
struct CatalogSnapshot {
    models: Vec<ModelInfo>,
    default_model: Option<String>,
}

impl ModelCatalog {
    /// Live catalog queried through a single ACP client.
    pub fn live_single(client: Arc<AcpClient>, cwd: String) -> Self {
        Self {
            source: CatalogSource::Single(client),
            cwd: Some(cwd),
            cache: Mutex::new(None),
        }
    }

    /// Live catalog queried through the router's serve instances.
    pub fn live_router(router: Arc<CodeBuddyRouter>) -> Self {
        Self {
            source: CatalogSource::Router(router),
            cwd: None,
            cache: Mutex::new(None),
        }
    }

    /// Advertised models in upstream order.
    pub async fn list(&self) -> Result<Vec<ModelInfo>, BridgeError> {
        Ok(self.snapshot().await?.models)
    }

    /// CodeBuddy's current default model, used when a request omits `model`.
    pub async fn default_model(&self) -> Result<String, BridgeError> {
        self.snapshot().await?.default_model.ok_or_else(|| {
            BridgeError::UpstreamUnavailable("CodeBuddy reported no models".to_string())
        })
    }

    async fn snapshot(&self) -> Result<CatalogSnapshot, BridgeError> {
        {
            let cache = self.cache.lock().await;
            if let Some(cached) = cache.as_ref()
                && Instant::now() < cached.expires_at
            {
                return Ok(cached.snapshot.clone());
            }
        }
        // The upstream round-trip runs without the cache lock so a slow or hung
        // serve instance cannot stall every other `/v1/models` and default-model
        // lookup behind it.
        let fetched = match &self.source {
            CatalogSource::Single(client) => {
                let cwd = self.cwd.as_deref().unwrap_or(".");
                client.list_models(cwd).await
            }
            CatalogSource::Router(router) => router.list_models().await,
        };
        let failure = match fetched {
            Ok(reply) => match snapshot_from_reply(reply) {
                Some(snapshot) => {
                    let mut cache = self.cache.lock().await;
                    *cache = Some(CachedCatalog {
                        expires_at: Instant::now() + LIVE_MODELS_TTL,
                        snapshot: snapshot.clone(),
                    });
                    return Ok(snapshot);
                }
                None => BridgeError::UpstreamUnavailable(
                    "CodeBuddy returned an empty model catalog".to_string(),
                ),
            },
            Err(err) => err,
        };
        tracing::warn!(error = %failure, "failed to fetch CodeBuddy model catalog");
        let mut cache = self.cache.lock().await;
        if let Some(cached) = cache.as_mut() {
            cached.expires_at = Instant::now() + LIVE_MODELS_FAILURE_TTL;
            return Ok(cached.snapshot.clone());
        }
        Err(failure)
    }
}

fn snapshot_from_reply(reply: AvailableModels) -> Option<CatalogSnapshot> {
    let models: Vec<ModelInfo> = reply
        .models
        .into_iter()
        .map(|model| ModelInfo {
            id: model.id,
            name: model.name,
        })
        .collect();
    if models.is_empty() {
        return None;
    }
    let default_model = reply
        .current_model
        .filter(|id| !id.trim().is_empty())
        .or_else(|| models.first().map(|model| model.id.clone()));
    Some(CatalogSnapshot {
        models,
        default_model,
    })
}
