use crate::commands::resp;
use crate::errors::CommandExecutionError;
use crate::redis_state::{Client, RedisState, ValueType};

use std::cmp::min;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug)]
pub(crate) enum ListCommand {
    Llen {
        key: String,
    },
    Rpush {
        key: String,
        values: Vec<String>,
    },
    Lpush {
        key: String,
        values: Vec<String>,
    },
    Lpop {
        key: String,
        count: usize,
    },
    Blpop {
        key: String,
        timeout: f64,
    },
    Lrange {
        key: String,
        start: isize,
        end: isize,
    },
}

pub(crate) fn execute_list_command(
    client: &mut Client,
    command: ListCommand,
    state: Arc<Mutex<RedisState>>,
) -> Result<String, CommandExecutionError> {
    let result = 'block_match: {
        match command {
            ListCommand::Rpush { key, values } => {
                let mut state_guard = state.lock().unwrap();
                let list = state_guard.store.get_mut_list(&key)?;
                for v in values {
                    list.push_back(v);
                }
                resp::encode::integer(list.len() as i64)
            }
            ListCommand::Lpush { key, values } => {
                let mut state_guard = state.lock().unwrap();
                let list = state_guard.store.get_mut_list(&key)?;
                for v in values {
                    list.push_front(v);
                }
                resp::encode::integer(list.len() as i64)
            }
            ListCommand::Llen { key } => {
                let state_guard = state.lock().unwrap();
                match state_guard.store.get_list(&key)? {
                    Some(list) => resp::encode::integer(list.len()),
                    None => resp::encode::integer(0),
                }
            }
            ListCommand::Lpop { key, count } => {
                let mut state_guard = state.lock().unwrap();
                let list = state_guard.store.get_mut_list(&key)?;

                let mut return_array = Vec::new();
                for _ in 0..count {
                    if let Some(element) = list.pop_front() {
                        return_array.push(element);
                    } else {
                        break;
                    }
                }

                if count == 1 {
                    resp::encode::bulk_string(&return_array[0])
                } else {
                    resp::encode::array(return_array.iter())
                }
            }

            ListCommand::Blpop { key, timeout } => {
                state
                    .lock()
                    .unwrap()
                    .blpop_queue
                    .entry(key.clone())
                    .or_default()
                    .push_back(client.id);

                let timeout = (timeout * 1000.0) as u64;
                let timeout = if timeout > 0 {
                    Some(Instant::now() + Duration::from_millis(timeout))
                } else {
                    None
                };
                let result = loop {
                    if let Some(timeout) = timeout
                        && Instant::now() >= timeout
                    {
                        break resp::encode::null_array();
                    }

                    let mut state_guard = state.lock().unwrap();

                    if state_guard
                        .blpop_queue
                        .get(&key)
                        .unwrap()
                        .iter()
                        .next()
                        .unwrap()
                        != &client.id
                    {
                        continue;
                    }

                    let list = state_guard.store.get_mut_list(&key)?;

                    if let Some(element) = list.pop_front() {
                        break resp::encode::array([key.clone(), element].iter());
                    }
                };
                state
                    .lock()
                    .unwrap()
                    .blpop_queue
                    .get_mut(&key)
                    .unwrap()
                    .retain(|x| x != &client.id);
                result
            }

            ListCommand::Lrange { key, start, end } => {
                let state_guard = state.lock().unwrap();
                println!("store: {:?}", state_guard.store);

                let list = match state_guard.store.get_list(&key)? {
                    Some(value) => value,
                    None => {
                        println!("I am in the block");
                        break 'block_match resp::encode::array(std::iter::empty());
                    }
                };

                let end: usize = if end < 0 {
                    if end.unsigned_abs() > list.len() {
                        0
                    } else {
                        (list.len() as isize + end).unsigned_abs()
                    }
                } else {
                    end as usize
                };

                let start: usize = if start < 0 {
                    if start.unsigned_abs() > list.len() {
                        0
                    } else {
                        (list.len() as isize + start).unsigned_abs()
                    }
                } else {
                    start as usize
                };

                let end = min(end, list.len() - 1);

                if start >= end {
                    break 'block_match resp::encode::array(std::iter::empty());
                }

                resp::encode::array(list.range(start..=end))
            }
        }
    };

    Ok(result)
}
