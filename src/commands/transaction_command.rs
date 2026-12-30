use crate::commands::{execute_command, resp};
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
    Exec,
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
            TransactionCommand::Multi => {
                client.switch_transaction_on();
                resp::encode::simple_string("OK")
            }
            TransactionCommand::Exec => {
                if !client.is_in_transaction() {
                    return Err(CommandExecutionError::ExecWithoutMultiError);
                }
                client.switch_transaction_off();

                // execute_command(client, command, state),
                let result_transactions = Vec::new();

                resp::encode::array(result_transactions.iter())
            }
        }
    };

    Ok(result)
}
