use std::sync::Arc;

pub type Result<T> = std::result::Result<T, DatabaseError>;

#[derive(Debug, Clone)]
pub enum DatabaseError {
    TableAlreadyExists { name: String },
    TableNotFound { name: String },
    InvalidData { reason: String },
    InvalidTableSchema { reason: String },
    IoError { error: Arc<std::io::Error> },
}

impl From<std::io::Error> for DatabaseError {
    fn from(error: std::io::Error) -> Self {
        Self::IoError {
            error: Arc::new(error),
        }
    }
}

impl From<uuid::Error> for DatabaseError {
    fn from(error: uuid::Error) -> Self {
        Self::InvalidData {
            reason: format!("invalid uuid: {error}"),
        }
    }
}
