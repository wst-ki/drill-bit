use thiserror::Error;

#[derive(Debug, Error)]
pub enum DrillError {
    #[error("{0}")]
    Config(String),
    #[error("{0}")]
    Source(String),
    #[error("{0}")]
    Download(String),
    #[error("retryable: {0}")]
    Retryable(String),
    #[error("本地文件系统异常: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, DrillError>;
