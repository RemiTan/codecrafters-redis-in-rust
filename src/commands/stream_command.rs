use crate::redis_state::{RedisState, StoredValue, ValueType};
use crate::{commands::resp, errors::CommandExecutionError};

use std::cmp::min;
use std::time::{SystemTime, UNIX_EPOCH};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub(crate) enum StreamCommand {
    Xadd(String, String, VecDeque<String>),
    Xrange(String, String, String),
    Xread(VecDeque<(String, String)>, Option<u64>),
}
pub(crate) fn execute_stream_command(
    _client_id: usize,
    command: StreamCommand,
    state: Arc<Mutex<RedisState>>,
) -> Result<String, CommandExecutionError> {
    let result = 'block_match: {
        match command {
            StreamCommand::Xadd(stream_key, id, key_values) => {
                let mut state_guard = state.lock().unwrap();
                let stored_value =
                    state_guard
                        .store
                        .entry(stream_key)
                        .or_insert_with(|| StoredValue {
                            value: ValueType::Stream(VecDeque::new()),
                            expire_at: None,
                        });

                let id = match &mut stored_value.value {
                    ValueType::Stream(events) => {
                        let id = match events.iter().last() {
                            Some(last_event) => match id.as_str() {
                                "0-0" => return Err(CommandExecutionError::InvalidStreamIdValue),
                                id if id.ends_with("*") => {
                                    let starting_pattern = if id == "*" {
                                        SystemTime::now()
                                            .duration_since(UNIX_EPOCH)
                                            .unwrap()
                                            .as_millis()
                                            .to_string()
                                            + "-"
                                    } else {
                                        id.replace("*", "")
                                    };

                                    let sequence_number: usize =
                                        if last_event.0.starts_with(&starting_pattern) {
                                            last_event
                                                .0
                                                .split("-")
                                                .last()
                                                .unwrap()
                                                .parse::<usize>()
                                                .unwrap()
                                                + 1
                                        } else {
                                            0
                                        };

                                    starting_pattern + &sequence_number.to_string()
                                }
                                id if id <= last_event.0.as_str() => return Err(
                                    CommandExecutionError::InvalidStreamIdMustBeGreaterLastEvent,
                                ),
                                id => id.to_string(),
                            },
                            None => match id.as_str() {
                                "0-0" => {
                                    return Err(CommandExecutionError::InvalidStreamIdValue);
                                }
                                "0-*" => "0-1".to_string(),
                                "*" => {
                                    SystemTime::now()
                                        .duration_since(UNIX_EPOCH)
                                        .unwrap()
                                        .as_millis()
                                        .to_string()
                                        + "-0"
                                }
                                id if id.ends_with("*") => id.replace("*", "0"),
                                id => id.to_string(),
                            },
                        };

                        events.push_back((id.clone(), key_values));
                        id
                    }
                    _ => return Err(CommandExecutionError::WrongType),
                };

                resp::encode::bulk_string(&id)
            }

            StreamCommand::Xrange(stream_key, start, end) => {
                let state_guard = state.lock().unwrap();
                let stored_value = match state_guard.store.get(&stream_key) {
                    Some(value) => value,
                    None => break 'block_match resp::encode::null_array(),
                };

                match &stored_value.value {
                    ValueType::Stream(events) => {
                        resp::encode::stream(events.iter().filter(|event| {
                            (start == "-" || start <= event.0) && (end == "+" || event.0 <= end)
                        }))
                    }

                    _ => return Err(CommandExecutionError::WrongType),
                }
            }

            StreamCommand::Xread(stream_key_id_pairs, blocking_timeout) => {
                let blocking = blocking_timeout.is_some();
                let timeout = if blocking_timeout.is_some_and(|t| t > 0) {
                    Some(Instant::now() + Duration::from_millis(blocking_timeout.unwrap()))
                } else {
                    None
                };

                let mut output = format!("*{}\r\n", stream_key_id_pairs.len());
                for (stream_key, id) in stream_key_id_pairs {
                    let mut filter_old_events: Option<Vec<String>> = None;
                    loop {
                        let state_guard = state.lock().unwrap();
                        if timeout.is_some_and(|t| Instant::now() >= t) {
                            break 'block_match resp::encode::null_array();
                        }
                        let stored_value = match state_guard.store.get(&stream_key) {
                            Some(value) => value,
                            None => {
                                if blocking {
                                    continue;
                                } else {
                                    return Err(CommandExecutionError::MissingKey);
                                }
                            }
                        };

                        if id == "$" && filter_old_events.is_none() {
                            filter_old_events = match &stored_value.value {
                                ValueType::Stream(events) => {
                                    Some(events.iter().map(|(id, _)| id.to_string()).collect())
                                }
                                _ => return Err(CommandExecutionError::WrongType),
                            };
                        }

                        output += &match &stored_value.value {
                            ValueType::Stream(events)
                                if blocking
                                    && events
                                        .iter()
                                        .filter(|event| {
                                            event.0 > id
                                                && (filter_old_events.is_none()
                                                    || filter_old_events
                                                        .as_ref()
                                                        .is_some_and(|l| !l.contains(&event.0)))
                                        })
                                        .count()
                                        == 0 =>
                            {
                                continue;
                            }
                            ValueType::Stream(events) => resp::encode::stream_with_stream_key(
                                &stream_key,
                                events.iter().filter(|event| {
                                    event.0 > id
                                        && (filter_old_events.is_none()
                                            || filter_old_events
                                                .as_ref()
                                                .is_some_and(|l| !l.contains(&event.0)))
                                }),
                            ),
                            _ => return Err(CommandExecutionError::WrongType),
                        };

                        break;
                    }
                }
                output
            }
        }
    };

    Ok(result)
}
