pub mod cf_proxy;
pub mod cf_r2;
pub mod colab_rclone;
pub mod direct;
pub mod openlist;

use std::path::Path;

use serde::Serialize;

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

    pub async fn pull(
        &self,
        target: &SourceTarget,
        output: &Path,
        chunk_mib: Option<usize>,
        concurrency: usize,
        retries: usize,
    ) -> Result<DownloadReport> {
        match self {
            RelayKind::Direct(r) => {
                r.pull(target, output, chunk_mib, concurrency, retries).await
            }
            RelayKind::CfProxy(r) => {
                r.pull(target, output, chunk_mib, concurrency, retries).await
            }
            RelayKind::CfR2(r) => {
                r.pull(target, output, chunk_mib, concurrency, retries).await
            }
            RelayKind::OpenList(r) => {
                r.pull(target, output, chunk_mib, concurrency, retries).await
            }
            RelayKind::ColabRclone(r) => {
                r.pull(target, output, chunk_mib, concurrency, retries).await
            }
        }
    }
}
