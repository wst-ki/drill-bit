pub mod cf_proxy;
pub mod cf_r2;
pub mod colab_rclone;
pub mod direct;
pub mod openlist;

use std::path::Path;
use std::sync::Arc;

use serde::Serialize;
use tokio::sync::Semaphore;

use crate::client::DownloadReport;
use crate::error::Result;
use crate::source::SourceTarget;

#[derive(Debug, Clone, Serialize)]
pub struct ProbeInfo {
    pub relay: String,
    pub target: String,
    pub size: Option<u64>,
    pub ranged: bool,
    pub note: String,
}

pub enum RelayKind {
    Direct(direct::DirectRelay),
    CfProxy(cf_proxy::CfProxyRelay),
    CfR2(cf_r2::CfR2Relay),
    OpenList(openlist::OpenListRelay),
    ColabRclone(colab_rclone::ColabRcloneRelay),
}

impl RelayKind {
    pub async fn probe(&self, target: &SourceTarget) -> Result<ProbeInfo> {
        match self {
            RelayKind::Direct(r) => r.probe(target).await,
            RelayKind::CfProxy(r) => r.probe(target).await,
            RelayKind::CfR2(r) => r.probe(target).await,
            RelayKind::OpenList(r) => r.probe(target).await,
            RelayKind::ColabRclone(r) => r.probe(target).await,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn pull(
        &self,
        target: &SourceTarget,
        output: &Path,
        chunk_mib: Option<usize>,
        concurrency: usize,
        retries: usize,
        storage_mode: &str,
        shared_semaphore: Option<Arc<Semaphore>>,
        progress_prefix: &str,
    ) -> Result<DownloadReport> {
        match self {
            RelayKind::Direct(r) => {
                r.pull_with_options(
                    target,
                    output,
                    chunk_mib,
                    concurrency,
                    retries,
                    storage_mode,
                    shared_semaphore,
                    progress_prefix,
                )
                .await
            }
            RelayKind::CfProxy(r) => {
                r.pull_with_options(
                    target,
                    output,
                    chunk_mib,
                    concurrency,
                    retries,
                    storage_mode,
                    shared_semaphore,
                    progress_prefix,
                )
                .await
            }
            RelayKind::CfR2(r) => {
                r.pull_with_options(
                    target,
                    output,
                    chunk_mib,
                    concurrency,
                    retries,
                    storage_mode,
                    shared_semaphore,
                    progress_prefix,
                )
                .await
            }
            RelayKind::OpenList(r) => {
                r.pull_with_options(
                    target,
                    output,
                    chunk_mib,
                    concurrency,
                    retries,
                    storage_mode,
                    shared_semaphore,
                    progress_prefix,
                )
                .await
            }
            RelayKind::ColabRclone(r) => {
                r.pull(target, output, chunk_mib, concurrency, retries).await
            }
        }
    }
}
