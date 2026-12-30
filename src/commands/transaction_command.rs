use crate::commands::resp;
use crate::errors::CommandExecutionError;
use crate::redis_state::{Client, RedisState, ValueType};

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub(crate) enum TransactionCommand {
    Incr { key: String },
    Multi,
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
            TransactionCommand::Multi {} => {
                client.switch_transaction_on();
                resp::encode::simple_string("OK")
            }
        }
    };

    Ok(result)
}
