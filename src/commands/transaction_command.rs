use crate::commands::{execute_command, resp};
use crate::errors::CommandExecutionError;
use crate::redis_state::{Client, RedisState, StoredValue, ValueType};

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug)]
pub(crate) enum TransactionCommand {
    Incr { key: String },
    Multi,
    Exec,
    Discard,
    Watch { key: String },
}

pub(crate) fn execute_transaction_command(
    client: &mut Client,
    command: TransactionCommand,
    state: Arc<Mutex<RedisState>>,
) -> Result<String, CommandExecutionError> {
    let result = {
        match command {
            TransactionCommand::Incr { key } => {
                resp::encode::integer(state.lock().unwrap().store.incr(&key)?)
            }
            TransactionCommand::Watch { key } => {
                if client.is_in_transaction() {
                    return Err(CommandExecutionError::WatchAfterMultiError);
                }

                let state_guard = state.lock().unwrap();
                let stored_value = state_guard.store.get_stored_value(&key)?;
                client.add_key_to_watch(key, stored_value.cloned());
                resp::encode::simple_string("OK")
            }
            TransactionCommand::Multi => {
                client.start_transaction();
                resp::encode::simple_string("OK")
            }
            TransactionCommand::Discard => {
                if !client.is_in_transaction() {
                    return Err(CommandExecutionError::DiscardWithoutMultiError);
                }
                client.flush_out_transaction();
                resp::encode::simple_string("OK")
            }
            TransactionCommand::Exec => {
                if !client.is_in_transaction() {
                    return Err(CommandExecutionError::ExecWithoutMultiError);
                }
                let queue = client.flush_out_transaction();

                if !client.is_watch_keys_empty() {
                    let watch_keys = client.flush_out_watch_keys();
                    let state_guard = state.lock().unwrap();
                    for (key, value) in watch_keys {
                        if value.as_ref() != state_guard.store.get_stored_value(&key)? {
                            return Ok(resp::encode::null_array());
                        }
                    }
                }

                let mut output = Vec::new();

                for command in queue {
                    output.push(
                        execute_command(client, command, Arc::clone(&state))
                            .unwrap_or_else(resp::encode::error_message),
                    );
                }

                resp::encode::exec_array(output.iter())
            }
        }
    };

    Ok(result)
}
