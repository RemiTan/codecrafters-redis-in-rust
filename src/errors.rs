use std::fmt;

#[derive(Debug)]
pub(crate) enum DecodeError {
    InvalidFormat,
    InvalidArrayLength,
    InvalidArgument,
    UnknownOrInvalidCommand,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFormat => write!(f, "Invalid RESP format"),
            Self::InvalidArrayLength => write!(f, "Invalid array length"),
            Self::InvalidArgument => write!(f, "Invalid command argument"),
            Self::UnknownOrInvalidCommand => write!(f, "Unknown or invalid command"),
        }
    }
}

impl std::error::Error for DecodeError {}

#[derive(Debug)]
pub(crate) enum CommandExecutionError {
    WrongType,
    InvalidStreamIdMustBeGreaterLastEvent,
    InvalidStreamIdValue,
    InvalidInteger,
    ExecWithoutMultiError,
    DiscardWithoutMultiError,
    WatchAfterMultiError,
    MissingKey,
}

impl fmt::Display for CommandExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongType => write!(
                f,
                "WRONGTYPE Operation against a key holding the wrong kind of value"
            ),
            Self::InvalidStreamIdMustBeGreaterLastEvent => write!(
                f,
                "ERR The ID specified in XADD is equal or smaller than the target stream top item"
            ),
            Self::InvalidStreamIdValue => {
                write!(f, "ERR The ID specified in XADD must be greater than 0-0")
            }
            Self::InvalidInteger => {
                write!(f, "ERR value is not an integer or out of range")
            }
            Self::ExecWithoutMultiError => {
                write!(f, "ERR EXEC without MULTI")
            }
            Self::DiscardWithoutMultiError => {
                write!(f, "ERR DISCARD without MULTI")
            }
            Self::WatchAfterMultiError => {
                write!(f, "ERR WATCH inside MULTI is not allowed")
            }
            Self::MissingKey => {
                write!(f, "MISSING The provided key does not exist.")
            }
        }
    }
}
impl std::error::Error for CommandExecutionError {}
