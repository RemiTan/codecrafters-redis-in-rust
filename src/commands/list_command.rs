use crate::commands::resp;
use crate::errors::CommandExecutionError;
use crate::redis_state::{RedisState, StoredValue, ValueType};

use std::cmp::min;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub(crate) enum ListCommand {
    Llen(String),
    Rpush(String, Vec<String>),
    Lpush(String, Vec<String>),
    Lpop(String, usize),
    Blpop(String, f64),
    Lrange(String, isize, isize),
}

pub(crate) fn execute_list_command(
    client_id: usize,
    command: ListCommand,
    state: Arc<Mutex<RedisState>>,
) -> Result<String, CommandExecutionError> {
    let result = 'block_match: {
        match command {
            ListCommand::Rpush(key, values) => {
                let mut state_guard = state.lock().unwrap();
                let stored_value = state_guard.store.entry(key).or_insert_with(|| StoredValue {
                    value: ValueType::List(VecDeque::new()),
                    expire_at: None,
                });
                match &mut stored_value.value {
                    ValueType::List(list) => {
                        for v in values {
                            list.push_back(v);
                        }
                        resp::encode::integer(list.len() as i64)
                    }
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }
            ListCommand::Lpush(key, values) => {
                let mut state_guard = state.lock().unwrap();
                let stored_value = state_guard.store.entry(key).or_insert_with(|| StoredValue {
                    value: ValueType::List(VecDeque::new()),
                    expire_at: None,
                });
                match &mut stored_value.value {
                    ValueType::List(list) => {
                        for v in values {
                            list.push_front(v);
                        }
                        resp::encode::integer(list.len() as i64)
                    }
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }
            ListCommand::Llen(key) => {
                let state_guard = state.lock().unwrap();
                let stored_value = match state_guard.store.get(&key) {
                    Some(value) => value,
                    None => break 'block_match resp::encode::integer(0),
                };

                match &stored_value.value {
                    ValueType::List(list) => resp::encode::integer(list.len()),
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }
            ListCommand::Lpop(key, count) => {
                let mut state_guard = state.lock().unwrap();
                let stored_value = match state_guard.store.get_mut(&key) {
                    Some(value) => value,
                    None => break 'block_match resp::encode::null_bulk_string(),
                };
                match &mut stored_value.value {
                    ValueType::List(list) => {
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
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }

            ListCommand::Blpop(key, timeout) => {
                state
                    .lock()
                    .unwrap()
                    .blpop_queue
                    .entry(key.clone())
                    .or_default()
                    .push_back(client_id);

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
                        != &client_id
                    {
                        continue;
                    }

                    let stored_value = match state_guard.store.get_mut(&key) {
                        Some(value) => value,
                        None => {
                            continue;
                        }
                    };

                    let element = match &mut stored_value.value {
                        ValueType::List(list) => list.pop_front(),
                        _ => return Err(CommandExecutionError::WrongType),
                    };

                    if let Some(element) = element {
                        println!("found an element");
                        break resp::encode::array([key.clone(), element].iter());
                    }
                };
                state
                    .lock()
                    .unwrap()
                    .blpop_queue
                    .get_mut(&key)
                    .unwrap()
                    .retain(|x| x != &client_id);
                result
            }

            ListCommand::Lrange(key, start, end) => {
                let state_guard = state.lock().unwrap();
                println!("store: {:?}", state_guard.store);
                let stored_value = match state_guard.store.get(&key) {
                    Some(value) => value,
                    None => {
                        println!("I am in the block");
                        break 'block_match resp::encode::array(std::iter::empty());
                    }
                };

                match &stored_value.value {
                    ValueType::List(list) => {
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
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }
        }
    };

    Ok(result)
}
