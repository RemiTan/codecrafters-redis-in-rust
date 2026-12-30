pub mod basic_command;
pub mod list_command;
pub mod resp;
pub mod stream_command;

use crate::commands::basic_command::{BasicCommand, execute_basic_command};
use crate::commands::list_command::{ListCommand, execute_list_command};
use crate::commands::stream_command::{StreamCommand, execute_stream_command};

use crate::errors::CommandExecutionError;
use crate::redis_state::RedisState;

use std::{
    cmp::min,
    collections::{HashMap, VecDeque},
    fmt,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub(crate) enum CommandType {
    Basic(BasicCommand),
    List(ListCommand),
    Stream(StreamCommand),
}

pub(crate) fn execute_command(
    client_id: usize,
    command: CommandType,
    state: Arc<Mutex<RedisState>>,
) -> Result<String, CommandExecutionError> {
    match command {
        CommandType::Basic(basic_command) => execute_basic_command(client_id, basic_command, state),
        CommandType::List(list_command) => execute_list_command(client_id, list_command, state),
        CommandType::Stream(stream_command) => {
            execute_stream_command(client_id, stream_command, state)
        }
    }
}
