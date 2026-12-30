use crate::commands::resp;
use crate::errors::CommandExecutionError;
use crate::redis_state::{RedisState, StoredValue, ValueType};

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub(crate) enum BasicCommand {
    Ping,
    Type(String),
    Echo(String),
    Set(String, String, Option<u64>),
    Get(String),
}

pub(crate) fn execute_basic_command(
    _client_id: usize,
    command: BasicCommand,
    state: Arc<Mutex<RedisState>>,
) -> Result<String, CommandExecutionError> {
    let result = {
        match command {
            BasicCommand::Ping => resp::encode::simple_string("PONG"),
            BasicCommand::Echo(message) => resp::encode::bulk_string(&message),
            BasicCommand::Set(key, value, timeout) => {
                let expire_at: Option<Instant> =
                    timeout.map(|v| Instant::now() + Duration::from_millis(v));

                state.lock().unwrap().store.insert(
                    key,
                    StoredValue {
                        value: ValueType::String(value),
                        expire_at,
                    },
                );
                resp::encode::simple_string("OK")
            }
            BasicCommand::Get(key) => {
                let mut store_guard = state.lock().unwrap();
                match store_guard.store.get(&key) {
                    Some(value)
                        if value
                            .expire_at
                            .is_some_and(|expire_at| expire_at <= Instant::now()) =>
                    {
                        store_guard.store.remove(&key);
                        resp::encode::null_bulk_string()
                    }
                    Some(value) => match &value.value {
                        ValueType::String(s) => resp::encode::bulk_string(s),
                        _ => return Err(CommandExecutionError::WrongType),
                    },

                    None => resp::encode::null_bulk_string(),
                }
            }
            BasicCommand::Type(key) => {
                let mut store_guard = state.lock().unwrap();
                match store_guard.store.get(&key) {
                    Some(value)
                        if value
                            .expire_at
                            .is_some_and(|expire_at| expire_at <= Instant::now()) =>
                    {
                        store_guard.store.remove(&key);
                        resp::encode::simple_string("none")
                    }
                    Some(value) => match &value.value {
                        ValueType::String(_) => resp::encode::simple_string("string"),
                        ValueType::List(_) => resp::encode::simple_string("list"),
                        ValueType::Stream(_) => resp::encode::simple_string("stream"),
                    },

                    None => resp::encode::simple_string("none"),
                }
            }
        }
    };

    Ok(result)
}
