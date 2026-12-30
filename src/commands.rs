pub mod basic_command;
pub mod list_command;
pub mod resp;
pub mod stream_command;
pub mod transaction_command;

use crate::commands::basic_command::{BasicCommand, execute_basic_command};
use crate::commands::list_command::{ListCommand, execute_list_command};
use crate::commands::stream_command::{StreamCommand, execute_stream_command};
use crate::commands::transaction_command::{TransactionCommand, execute_transaction_command};

use crate::errors::CommandExecutionError;
use crate::redis_state::{Client, RedisState};

use std::sync::{Arc, Mutex};

#[derive(Debug)]
pub(crate) enum CommandType {
    Basic(BasicCommand),
    List(ListCommand),
    Stream(StreamCommand),
    Transaction(TransactionCommand),
}

pub(crate) fn execute_command(
    client: &mut Client,
    command: CommandType,
    state: Arc<Mutex<RedisState>>,
) -> Result<String, CommandExecutionError> {
    match command {
        CommandType::Basic(basic_command) => execute_basic_command(client, basic_command, state),
        CommandType::List(list_command) => execute_list_command(client, list_command, state),
        CommandType::Stream(stream_command) => {
            execute_stream_command(client, stream_command, state)
        }
        CommandType::Transaction(transaction_command) => {
            execute_transaction_command(client, transaction_command, state)
        }
    }
}
