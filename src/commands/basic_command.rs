use crate::commands::resp;
use crate::errors::CommandExecutionError;
use crate::redis_state::{RedisState, ValueType};

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub(crate) enum BasicCommand {
    Ping,
    Type {
        key: String,
    },
    Echo {
        message: String,
    },
    Set {
        key: String,
        value: String,
        timeout: Option<u64>,
    },
    Incr {
        key: String,
    },
    Get {
        key: String,
    },
}

pub(crate) fn execute_basic_command(
    _client_id: usize,
    command: BasicCommand,
    state: Arc<Mutex<RedisState>>,
) -> Result<String, CommandExecutionError> {
    let result = {
        match command {
            BasicCommand::Ping => resp::encode::simple_string("PONG"),
            BasicCommand::Echo { message } => resp::encode::bulk_string(&message),
            BasicCommand::Get { key } => {
                let mut store_guard = state.lock().unwrap();
                match store_guard.store.get(&key)? {
                    Some(s) => resp::encode::bulk_string(&s),

                    None => resp::encode::null_bulk_string(),
                }
            }
            BasicCommand::Set {
                key,
                value,
                timeout,
            } => {
                state.lock().unwrap().store.set(key, value, timeout)?;
                resp::encode::simple_string("OK")
            }
            BasicCommand::Incr { key } => {
                resp::encode::integer(state.lock().unwrap().store.incr(&key)?)
            }

            BasicCommand::Type { key } => {
                let mut store_guard = state.lock().unwrap();
                resp::encode::simple_string(store_guard.store.get_value_type(&key))
            }
        }
    };

    Ok(result)
}
