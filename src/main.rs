#![allow(unused_imports)]
use std::{
    cmp::min,
    collections::{HashMap, VecDeque},
    fmt,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

struct StoredValue {
    value: ValueType,
    expire_at: Option<Instant>,
}

enum ValueType {
    String(String),
    List(VecDeque<String>),
}

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    let store = Arc::new(Mutex::new(HashMap::<String, StoredValue>::new()));
    let blpop_queue = Arc::new(Mutex::new(VecDeque::<usize>::new()));

    for (client_id, stream) in listener.incoming().enumerate() {
        let store_clone = Arc::clone(&store);
        let blpop_queue_clone = Arc::clone(&blpop_queue);
        match stream {
            Ok(_stream) => {
                println!("accepted new connection");
                thread::spawn(move || {
                    handle_connection(client_id, _stream, store_clone, blpop_queue_clone)
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn handle_connection(
    client_id: usize,
    mut stream: TcpStream,
    store: Arc<Mutex<HashMap<String, StoredValue>>>,
    blpop_queue: Arc<Mutex<VecDeque<usize>>>,
) {
    let mut buf = [0; 1024];
    loop {
        let bytes_read = stream.read(&mut buf).expect("Failed to read");

        if bytes_read == 0 {
            break;
        }

        let message = String::from_utf8_lossy(&buf[..bytes_read]);

        let command = resp_decode(message.to_string()).expect("Error: while decoding");
        let response = execute_command(
            client_id,
            command,
            Arc::clone(&store),
            Arc::clone(&blpop_queue),
        )
        .expect("Error: during the execution of the command");

        println!("message: {message:#?}");
        println!("response: {response:#?}");
        stream.write_all(response.as_bytes()).unwrap();
    }
}

#[derive(Debug)]
enum CommandExecutionError {
    WrongType,
}

impl fmt::Display for CommandExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongType => write!(f, "This command does not work with this type"),
        }
    }
}

impl std::error::Error for CommandExecutionError {}

fn execute_command(
    client_id: usize,
    command: Command,
    store: Arc<Mutex<HashMap<String, StoredValue>>>,
    blpop_queue: Arc<Mutex<VecDeque<usize>>>,
) -> Result<String, CommandExecutionError> {
    let result = 'block_match: {
        match command {
            Command::Ping => resp_encode::simple_string("PONG"),
            Command::Get(key) => {
                let mut store_guard = store.lock().unwrap();
                match store_guard.get(&key) {
                    Some(value)
                        if value
                            .expire_at
                            .is_some_and(|expire_at| expire_at <= Instant::now()) =>
                    {
                        store_guard.remove(&key);
                        resp_encode::null_bulk_string()
                    }
                    Some(value) => match &value.value {
                        ValueType::String(s) => resp_encode::bulk_string(s),
                        _ => return Err(CommandExecutionError::WrongType),
                    },

                    None => resp_encode::null_bulk_string(),
                }
            }
            Command::Set(key, value, timeout) => {
                let expire_at: Option<Instant> =
                    timeout.map(|v| Instant::now() + Duration::from_millis(v));

                store.lock().unwrap().insert(
                    key,
                    StoredValue {
                        value: ValueType::String(value),
                        expire_at,
                    },
                );
                resp_encode::simple_string("OK")
            }
            Command::Llen(key) => {
                let store_guard = store.lock().unwrap();
                let stored_value = match store_guard.get(&key) {
                    Some(value) => value,
                    None => break 'block_match resp_encode::integer(0),
                };

                match &stored_value.value {
                    ValueType::List(list) => resp_encode::integer(list.len()),
                    _ => return Err(CommandExecutionError::WrongType),
                }
            }
            Command::Rpush(key, values) => {
                let mut store_guard = store.lock().unwrap();
                let stored_value = store_guard.entry(key).or_insert_with(|| StoredValue {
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
                let mut store_guard = store.lock().unwrap();
                let stored_value = store_guard.entry(key).or_insert_with(|| StoredValue {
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
                let mut store_guard = store.lock().unwrap();
                let stored_value = match store_guard.get_mut(&key) {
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
                let timeout = (timeout * 1000.0) as u64;
                let timeout = if timeout > 0 {
                    Some(Instant::now() + Duration::from_millis(timeout))
                } else {
                    None
                };

                blpop_queue.lock().unwrap().push_back(client_id);

                loop {
                    if let Some(timeout) = timeout
                        && Instant::now() >= timeout
                    {
                        println!("timeout");
                        break resp_encode::null_array();
                    }

                    if blpop_queue.lock().unwrap().iter().next().unwrap() != &client_id {
                        continue;
                    }

                    let mut store_guard = store.lock().unwrap();
                    let stored_value = match store_guard.get_mut(&key) {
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
                        blpop_queue.lock().unwrap().pop_front();
                        break resp_encode::array([key, element].iter());
                    }
                }
            }

            Command::Lrange(key, start, end) => {
                let store_guard = store.lock().unwrap();
                let stored_value = match store_guard.get(&key) {
                    Some(value) => value,
                    None => return Ok(resp_encode::array(std::iter::empty())),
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
            Command::Echo(message) => resp_encode::bulk_string(&message),
        }
    };

    Ok(result)
}

mod resp_encode {
    use std::{fmt::Display, str::FromStr};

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
    pub(crate) fn null_array() -> String {
        String::from("*-1\r\n")
    }

    pub(crate) fn bulk_string(s: &str) -> String {
        format!("${}\r\n{}\r\n", s.len(), s)
    }
    pub(crate) fn null_bulk_string() -> String {
        String::from("$-1\r\n")
    }
}

enum Command {
    Ping,
    Echo(String),
    Set(String, String, Option<u64>),
    Get(String),
    Llen(String),
    Rpush(String, Vec<String>),
    Lpush(String, Vec<String>),
    Lpop(String, usize),
    Blpop(String, f64),
    Lrange(String, isize, isize),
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
        ("GET", 1) => Command::Get(args[0].to_string()),
        ("ECHO", 1) => Command::Echo(args[0].to_string()),
        ("PING", 0) => Command::Ping,
        _ => return Err(DecodeError::UnknownOrInvalidCommand),
    };
    Ok(command)
}
