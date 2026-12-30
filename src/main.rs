#![allow(unused_imports)]
use std::{
    cmp::min,
    collections::{HashMap, VecDeque, btree_map::Values},
    fmt,
    io::{Read, Write},
    iter::zip,
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

struct StoredValue {
    value: ValueType,
    expire_at: Option<Instant>,
}

enum ValueType {
    String(String),
    List(VecDeque<String>),
    Stream(VecDeque<(String, VecDeque<String>)>),
}

struct RedisState {
    store: HashMap<String, StoredValue>,
    blpop_queue: HashMap<String, VecDeque<usize>>,
}

impl RedisState {
    fn new() -> Self {
        RedisState {
            store: HashMap::new(),
            blpop_queue: HashMap::new(),
        }
    }
}

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    let state = Arc::new(Mutex::new(RedisState::new()));

    for (client_id, stream) in listener.incoming().enumerate() {
        let state_clone = Arc::clone(&state);
        match stream {
            Ok(_stream) => {
                println!("accepted new connection");
                thread::spawn(move || handle_connection(client_id, _stream, state_clone));
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn handle_connection(client_id: usize, mut stream: TcpStream, state: Arc<Mutex<RedisState>>) {
    let mut buf = [0; 1024];
    loop {
        let bytes_read = stream.read(&mut buf).expect("Failed to read");

        if bytes_read == 0 {
            break;
        }

        let message = String::from_utf8_lossy(&buf[..bytes_read]);

        let command = resp_decode(message.to_string()).expect("Error: while decoding");
        let response = execute_command(client_id, command, Arc::clone(&state))
            .unwrap_or_else(resp_encode::error_message);

        println!("message: {message:#?}");
        println!("response: {response:#?}");
        stream.write_all(response.as_bytes()).unwrap();
    }
}

#[derive(Debug)]
enum CommandExecutionError {
    WrongType,
    InvalidStreamIdMustBeGreaterLastEvent,
    InvalidStreamIdValue,
    MissingKey,
}

impl fmt::Display for CommandExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongType => write!(
                f,
                "WRONGTYPE Operation against a key holding the wrong kind of value"
            ),
            Self::InvalidStreamIdMustBeGreaterLastEvent => write!(
                f,
                "ERR The ID specified in XADD is equal or smaller than the target stream top item"
            ),
            Self::InvalidStreamIdValue => {
                write!(f, "ERR The ID specified in XADD must be greater than 0-0")
            }
            Self::MissingKey => {
                write!(f, "MISSING The provided key does not exist.")
            }
        }
    }
}

impl std::error::Error for CommandExecutionError {}

fn execute_command(
    client_id: usize,
    command: Command,
    state: Arc<Mutex<RedisState>>,
) -> Result<String, CommandExecutionError> {
    let result = 'block_match: {
        match command {
            Command::Ping => resp_encode::simple_string("PONG"),
            Command::Get(key) => {
                let mut store_guard = state.lock().unwrap();
                match store_guard.store.get(&key) {
                    Some(value)
                        if value
                            .expire_at
                            .is_some_and(|expire_at| expire_at <= Instant::now()) =>
                    {
                        store_guard.store.remove(&key);
                        resp_encode::null_bulk_string()
                    }
                    Some(value) => match &value.value {
                        ValueType::String(s) => resp_encode::bulk_string(s),
                        _ => return Err(CommandExecutionError::WrongType),
                    },

                    None => resp_encode::null_bulk_string(),
                }
            }
            Command::Type(key) => {
                let mut store_guard = state.lock().unwrap();
                match store_guard.store.get(&key) {
                    Some(value)
                        if value
                            .expire_at
                            .is_some_and(|expire_at| expire_at <= Instant::now()) =>
                    {
                        store_guard.store.remove(&key);
                        resp_encode::simple_string("none")
                    }
                    Some(value) => match &value.value {
                        ValueType::String(_) => resp_encode::simple_string("string"),
                        ValueType::List(_) => resp_encode::simple_string("list"),
                        ValueType::Stream(_) => resp_encode::simple_string("stream"),
                    },

                    None => resp_encode::simple_string("none"),
                }
            }
            Command::Set(key, value, timeout) => {
                let expire_at: Option<Instant> =
                    timeout.map(|v| Instant::now() + Duration::from_millis(v));

                state.lock().unwrap().store.insert(
                    key,
                    StoredValue {
                        value: ValueType::String(value),
                        expire_at,
                    },
                );
                resp_encode::simple_string("OK")
            }
            Command::Llen(key) => {
                let state_guard = state.lock().unwrap();
                let stored_value = match state_guard.store.get(&key) {
                    Some(value) => value,
                    None => break 'block_match resp_encode::integer(0),
                };

                match &stored_value.value {
                    ValueType::List(list) => resp_encode::integer(list.len()),
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }
            Command::Rpush(key, values) => {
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
                        resp_encode::integer(list.len() as i64)
                    }
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }
            Command::Lpush(key, values) => {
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
                        resp_encode::integer(list.len() as i64)
                    }
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }

            Command::Lpop(key, count) => {
                let mut state_guard = state.lock().unwrap();
                let stored_value = match state_guard.store.get_mut(&key) {
                    Some(value) => value,
                    None => break 'block_match resp_encode::null_bulk_string(),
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
                            resp_encode::bulk_string(&return_array[0])
                        } else {
                            resp_encode::array(return_array.iter())
                        }
                    }
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }

            Command::Blpop(key, timeout) => {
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
                        break resp_encode::null_array();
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
                        break resp_encode::array([key.clone(), element].iter());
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

            Command::Lrange(key, start, end) => {
                let state_guard = state.lock().unwrap();
                let stored_value = match state_guard.store.get(&key) {
                    Some(value) => value,
                    None => break 'block_match resp_encode::array(std::iter::empty()),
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
                            break 'block_match resp_encode::array(std::iter::empty());
                        }

                        resp_encode::array(list.range(start..=end))
                    }
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }
            Command::Xadd(stream_key, id, key_values) => {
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
                                "0-0" => return Err(CommandExecutionError::InvalidStreamIdValue),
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

                resp_encode::bulk_string(&id)
            }

            Command::Xrange(stream_key, start, end) => {
                let state_guard = state.lock().unwrap();
                let stored_value = match state_guard.store.get(&stream_key) {
                    Some(value) => value,
                    None => break 'block_match resp_encode::null_array(),
                };

                match &stored_value.value {
                    ValueType::Stream(events) => {
                        resp_encode::stream(events.iter().filter(|event| {
                            (start == "-" || start <= event.0) && (end == "+" || event.0 <= end)
                        }))
                    }

                    _ => return Err(CommandExecutionError::WrongType),
                }
            }

            Command::Xread(stream_key_id_pairs, blocking_timeout) => {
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
                            break 'block_match resp_encode::null_array();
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
                            ValueType::Stream(events) => resp_encode::stream_with_stream_key(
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

            Command::Echo(message) => resp_encode::bulk_string(&message),
        }
    };

    Ok(result)
}

mod resp_encode {
    use std::{
        collections::{VecDeque, binary_heap::Iter},
        fmt::Display,
        str::FromStr,
    };

    pub(crate) fn simple_string(s: &str) -> String {
        format!("+{s}\r\n")
    }

    pub(crate) fn integer(i: impl Display) -> String {
        format!(":{i}\r\n")
    }

    pub(crate) fn array<'a>(values: impl ExactSizeIterator<Item = &'a String>) -> String {
        let mut output = format!("*{}\r\n", values.len());
        for value in values {
            output += format!("${}\r\n{}\r\n", value.len(), value).as_str();
        }
        output
    }

    pub(crate) fn stream<'a>(
        events: impl Iterator<Item = &'a (String, VecDeque<String>)>,
    ) -> String {
        let mut output = String::new();
        let mut event_count = 0;
        for event in events {
            output += &format!(
                "*2\r\n{}{}",
                super::resp_encode::bulk_string(&event.0),
                super::resp_encode::array(event.1.iter())
            );
            event_count += 1;
        }

        format!("*{event_count}\r\n{output}")
    }
    pub(crate) fn stream_with_stream_key<'a>(
        stream_key: &str,
        events: impl Iterator<Item = &'a (String, VecDeque<String>)>,
    ) -> String {
        format!(
            "*2\r\n{}{}",
            super::resp_encode::bulk_string(stream_key),
            super::resp_encode::stream(events)
        )
    }

    pub(crate) fn null_array() -> String {
        String::from("*-1\r\n")
    }

    pub(crate) fn bulk_string(s: &str) -> String {
        format!("${}\r\n{}\r\n", s.len(), s)
    }
    pub(crate) fn null_bulk_string() -> String {
        String::from("$-1\r\n")
    }
    pub(crate) fn error_message(err: impl std::error::Error) -> String {
        format!("-{err}\r\n")
    }
}

enum Command {
    Ping,
    Type(String),
    Echo(String),
    Set(String, String, Option<u64>),
    Get(String),
    Llen(String),
    Rpush(String, Vec<String>),
    Lpush(String, Vec<String>),
    Lpop(String, usize),
    Blpop(String, f64),
    Lrange(String, isize, isize),
    Xadd(String, String, VecDeque<String>),
    Xrange(String, String, String),
    Xread(VecDeque<(String, String)>, Option<u64>),
}

#[derive(Debug)]
enum DecodeError {
    InvalidFormat,
    InvalidArrayLength,
    InvalidArgument,
    UnknownOrInvalidCommand,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFormat => write!(f, "Invalid RESP format"),
            Self::InvalidArrayLength => write!(f, "Invalid array length"),
            Self::InvalidArgument => write!(f, "Invalid command argument"),
            Self::UnknownOrInvalidCommand => write!(f, "Unknown or invalid command"),
        }
    }
}

impl std::error::Error for DecodeError {}

fn resp_decode(input: String) -> Result<Command, DecodeError> {
    let mut input = input.split("\r\n");

    let array_size: usize = input
        .next()
        .ok_or(DecodeError::InvalidFormat)?
        .strip_prefix('*')
        .ok_or(DecodeError::InvalidFormat)?
        .parse()
        .map_err(|_| DecodeError::InvalidFormat)?;

    if array_size == 0 {
        return Err(DecodeError::InvalidArrayLength);
    }

    let (Some(_), Some(raw_command)) = (input.next(), input.next()) else {
        return Err(DecodeError::InvalidFormat);
    };

    let mut args: Vec<&str> = Vec::new();
    while let (Some(_), Some(arg)) = (input.next(), input.next()) {
        args.push(arg);
    }

    if array_size - 1 != args.len() {
        return Err(DecodeError::InvalidArrayLength);
    }

    let command = match (raw_command.to_uppercase().as_str(), args.len()) {
        ("SET", 2) => Command::Set(args[0].to_string(), args[1].to_string(), None),
        ("SET", 4) => {
            let mut value: u64 = args[3].parse().map_err(|_| DecodeError::InvalidFormat)?;

            value = match args[2].to_uppercase().as_str() {
                "EX" => value * 1000,
                "PX" => value,
                _ => return Err(DecodeError::InvalidArgument),
            };

            Command::Set(args[0].to_string(), args[1].to_string(), Some(value))
        }
        ("LLEN", 1) => Command::Llen(args[0].to_string()),
        ("RPUSH", _args) if _args > 1 => {
            let mut args = args.iter();
            let key = args.next().unwrap().to_string();
            let values = args.map(|item| item.to_string()).collect();

            Command::Rpush(key, values)
        }
        ("LPUSH", _args) if _args > 1 => {
            let mut args = args.iter();
            let key = args.next().unwrap().to_string();
            let values = args.map(|item| item.to_string()).collect();

            Command::Lpush(key, values)
        }
        ("LPOP", 1..=2) => {
            let mut args = args.iter();
            let key = args.next().unwrap().to_string();

            let count = match args.next() {
                Some(s) => s.parse().map_err(|_| DecodeError::InvalidFormat)?,
                None => 1,
            };

            Command::Lpop(key, count)
        }
        ("BLPOP", 2) => {
            let mut args = args.iter();
            let key = args.next().unwrap().to_string();
            let timeout = args
                .next()
                .unwrap()
                .parse()
                .map_err(|_| DecodeError::InvalidFormat)?;

            Command::Blpop(key, timeout)
        }
        ("LRANGE", 3) => Command::Lrange(
            args[0].to_string(),
            args[1].parse().map_err(|_| DecodeError::InvalidFormat)?,
            args[2].parse().map_err(|_| DecodeError::InvalidFormat)?,
        ),
        ("XADD", _args) if _args >= 4 => {
            let stream_key = args[0].to_string();
            let id = args[1].to_string();
            let key_values = args[2..].iter().map(|item| item.to_string()).collect();
            Command::Xadd(stream_key, id, key_values)
        }
        ("XRANGE", 3) => Command::Xrange(
            args[0].to_string(),
            args[1].to_string(),
            args[2].to_string(),
        ),
        ("XREAD", _args_count) if _args_count >= 3 && args[0].to_uppercase() == "STREAMS" => {
            let args = args[1..].to_vec();

            if !args.len().is_multiple_of(2) {
                return Err(DecodeError::InvalidArrayLength);
            }
            let midpoint = args.len() / 2;
            let stream_key_id_pairs = args[..midpoint]
                .iter()
                .zip(args[midpoint..].iter())
                .map(|(key, id)| (key.to_string(), id.to_string()))
                .collect();

            Command::Xread(stream_key_id_pairs, None)
        }
        ("XREAD", _args_count)
            if _args_count >= 3
                && args[0].to_uppercase() == "BLOCK"
                && args[2].to_uppercase() == "STREAMS" =>
        {
            let timeout: u64 = args[1].parse().map_err(|_| DecodeError::InvalidFormat)?;

            let args = args[3..].to_vec();

            if !args.len().is_multiple_of(2) {
                return Err(DecodeError::InvalidArrayLength);
            }

            let midpoint = args.len() / 2;
            let stream_key_id_pairs = args[..midpoint]
                .iter()
                .zip(args[midpoint..].iter())
                .map(|(key, id)| (key.to_string(), id.to_string()))
                .collect();

            Command::Xread(stream_key_id_pairs, Some(timeout))
        }
        ("GET", 1) => Command::Get(args[0].to_string()),
        ("TYPE", 1) => Command::Type(args[0].to_string()),
        ("ECHO", 1) => Command::Echo(args[0].to_string()),
        ("PING", 0) => Command::Ping,
        _ => return Err(DecodeError::UnknownOrInvalidCommand),
    };
    Ok(command)
}
