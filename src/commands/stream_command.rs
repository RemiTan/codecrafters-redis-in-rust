use crate::redis_state::{Client, RedisState, ValueType};
use crate::{commands::resp, errors::CommandExecutionError};

use std::cmp::min;
use std::time::{SystemTime, UNIX_EPOCH};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug)]
pub(crate) enum StreamCommand {
    Xadd {
        stream_key: String,
        id: String,
        key_values: VecDeque<String>,
    },
    Xrange {
        stream_key: String,
        start: String,
        end: String,
    },
    Xread {
        stream_key_id_pairs: VecDeque<(String, String)>,
        blocking_timeout: Option<u64>,
    },
}

pub(crate) fn execute_stream_command(
    _client: &mut Client,
    command: StreamCommand,
    state: Arc<Mutex<RedisState>>,
) -> Result<String, CommandExecutionError> {
    let result = 'block_match: {
        match command {
            StreamCommand::Xadd {
                stream_key,
                id,
                key_values,
            } => {
                let mut state_guard = state.lock().unwrap();
                let events = state_guard.store.get_mut_stream(&stream_key)?;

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
                        id if id <= last_event.0.as_str() => {
                            return Err(
                                CommandExecutionError::InvalidStreamIdMustBeGreaterLastEvent,
                            );
                        }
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
                resp::encode::bulk_string(&id)
            }

            StreamCommand::Xrange {
                stream_key,
                start,
                end,
            } => {
                let state_guard = state.lock().unwrap();
                let events = match state_guard.store.get_stream(&stream_key)? {
                    Some(events) => events,
                    None => break 'block_match resp::encode::null_array(),
                };

                resp::encode::stream(events.iter().filter(|event| {
                    (start == "-" || start <= event.0) && (end == "+" || event.0 <= end)
                }))
            }

            StreamCommand::Xread {
                stream_key_id_pairs,
                blocking_timeout,
            } => {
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
                        let events = match state_guard.store.get_stream(&stream_key)? {
                            Some(events) => {
                                if id == "$" && filter_old_events.is_none() {
                                    filter_old_events =
                                        Some(events.iter().map(|(id, _)| id.to_string()).collect());
                                }
                                events
                            }
                            None => {
                                if blocking {
                                    if id == "$" && filter_old_events.is_none() {
                                        filter_old_events = Some(vec![]);
                                    }
                                    continue;
                                } else {
                                    return Err(CommandExecutionError::MissingKey);
                                }
                            }
                        };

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
                                == 0
                        {
                            continue;
                        }

                        output += &resp::encode::stream_with_stream_key(
                            &stream_key,
                            events.iter().filter(|event| {
                                event.0 > id
                                    && (filter_old_events.is_none()
                                        || filter_old_events
                                            .as_ref()
                                            .is_some_and(|l| !l.contains(&event.0)))
                            }),
                        );
                        break;
                    }
                }
                output
            }
        }
    };

    Ok(result)
}
