use std::sync::Arc;

pub type Result<T> = std::result::Result<T, DatabaseError>;

#[derive(Debug, Clone)]
pub enum DatabaseError {
    TableAlreadyExists { name: String },
    TableNotFound { name: String },
    InvalidData { reason: String },
    InvalidTableSchema { reason: String },
    IoError { error: Arc<std::io::Error> },
    QueryNotFound { id: String },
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

impl From<csv::Error> for DatabaseError {
    fn from(err: csv::Error) -> Self {
        let reason = err.to_string();
        match err.into_kind() {
            csv::ErrorKind::Io(io_err) => Self::from(io_err),
            _ => Self::InvalidData { reason },
        }
    }
}

impl From<std::num::ParseIntError> for DatabaseError {
    fn from(err: std::num::ParseIntError) -> Self {
        Self::InvalidData {
            reason: format!("invalid INT64: {err}"),
        }
    }
}

impl From<std::str::ParseBoolError> for DatabaseError {
    fn from(err: std::str::ParseBoolError) -> Self {
        Self::InvalidData {
            reason: format!("invalid BOOL: {err}"),
        }
    }
}
