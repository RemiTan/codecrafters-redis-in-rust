#![allow(unused_imports)]
mod commands;
mod errors;
mod redis_state;

use crate::commands::resp;
use crate::commands::{
    CommandType, basic_command::BasicCommand, list_command::ListCommand,
    stream_command::StreamCommand, transaction_command::TransactionCommand,
};
use crate::redis_state::{Client, RedisState};

use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
};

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
                thread::spawn(move || {
                    handle_connection(Client::build(client_id), _stream, state_clone)
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn handle_connection(mut client: Client, mut stream: TcpStream, state: Arc<Mutex<RedisState>>) {
    let mut buf = [0; 1024];
    loop {
        let bytes_read = stream.read(&mut buf).expect("Failed to read");

        if bytes_read == 0 {
            break;
        }

        let message = String::from_utf8_lossy(&buf[..bytes_read]);

        let command = resp_decode(message.to_string()).expect("Error: while decoding");

        let response = if client.is_in_transaction()
            && !matches!(
                command,
                CommandType::Transaction(TransactionCommand::Exec)
                    | CommandType::Transaction(TransactionCommand::Discard)
                    | CommandType::Transaction(TransactionCommand::Watch { .. })
            ) {
            client.push_command(command);
            resp::encode::simple_string("QUEUED")
        } else {
            commands::execute_command(&mut client, command, Arc::clone(&state))
                .unwrap_or_else(resp::encode::error_message)
        };

        println!("message: {message:#?}");
        println!("response: {response:#?}");
        stream.write_all(response.as_bytes()).unwrap();
    }
}

//TODO(R): refacto and move to respective command
fn resp_decode(input: String) -> Result<CommandType, errors::DecodeError> {
    let mut input = input.split("\r\n");

    let array_size: usize = input
        .next()
        .ok_or(errors::DecodeError::InvalidFormat)?
        .strip_prefix('*')
        .ok_or(errors::DecodeError::InvalidFormat)?
        .parse()
        .map_err(|_| errors::DecodeError::InvalidFormat)?;

    if array_size == 0 {
        return Err(errors::DecodeError::InvalidArrayLength);
    }

    let (Some(_), Some(raw_command)) = (input.next(), input.next()) else {
        return Err(errors::DecodeError::InvalidFormat);
    };

    let mut args: Vec<&str> = Vec::new();
    while let (Some(_), Some(arg)) = (input.next(), input.next()) {
        args.push(arg);
    }

    if array_size - 1 != args.len() {
        return Err(errors::DecodeError::InvalidArrayLength);
    }

    let command = match (raw_command.to_uppercase().as_str(), args.len()) {
        ("PING", 0) => CommandType::Basic(BasicCommand::Ping),
        ("TYPE", 1) => CommandType::Basic(BasicCommand::Type {
            key: args[0].to_string(),
        }),
        ("ECHO", 1) => CommandType::Basic(BasicCommand::Echo {
            message: args[0].to_string(),
        }),
        ("GET", 1) => CommandType::Basic(BasicCommand::Get {
            key: args[0].to_string(),
        }),
        ("SET", 2) => CommandType::Basic(BasicCommand::Set {
            key: args[0].to_string(),
            value: args[1].to_string(),
            timeout: None,
        }),
        ("SET", 4) => {
            let mut timeout: u64 = args[3]
                .parse()
                .map_err(|_| errors::DecodeError::InvalidFormat)?;

            timeout = match args[2].to_uppercase().as_str() {
                "EX" => timeout * 1000,
                "PX" => timeout,
                _ => return Err(errors::DecodeError::InvalidArgument),
            };

            CommandType::Basic(BasicCommand::Set {
                key: args[0].to_string(),
                value: args[1].to_string(),
                timeout: Some(timeout),
            })
        }
        ("INCR", 1) => CommandType::Transaction(TransactionCommand::Incr {
            key: args[0].to_string(),
        }),

        ("WATCH", 1) => CommandType::Transaction(TransactionCommand::Watch {
            key: args[0].to_string(),
        }),
        ("MULTI", 0) => CommandType::Transaction(TransactionCommand::Multi),
        ("EXEC", 0) => CommandType::Transaction(TransactionCommand::Exec),
        ("DISCARD", 0) => CommandType::Transaction(TransactionCommand::Discard),
        ("LLEN", 1) => CommandType::List(ListCommand::Llen {
            key: args[0].to_string(),
        }),
        ("RPUSH", _args) if _args > 1 => {
            let mut args = args.iter();
            let key = args.next().unwrap().to_string();
            let values = args.map(|item| item.to_string()).collect();

            CommandType::List(ListCommand::Rpush { key, values })
        }
        ("LPUSH", _args) if _args > 1 => {
            let mut args = args.iter();
            let key = args.next().unwrap().to_string();
            let values = args.map(|item| item.to_string()).collect();

            CommandType::List(ListCommand::Lpush { key, values })
        }
        ("LPOP", 1..=2) => {
            let mut args = args.iter();
            let key = args.next().unwrap().to_string();

            let count = match args.next() {
                Some(s) => s.parse().map_err(|_| errors::DecodeError::InvalidFormat)?,
                None => 1,
            };

            CommandType::List(ListCommand::Lpop { key, count })
        }
        ("BLPOP", 2) => {
            let mut args = args.iter();
            let key = args.next().unwrap().to_string();
            let timeout = args
                .next()
                .unwrap()
                .parse()
                .map_err(|_| errors::DecodeError::InvalidFormat)?;

            CommandType::List(ListCommand::Blpop { key, timeout })
        }
        ("LRANGE", 3) => CommandType::List(ListCommand::Lrange {
            key: args[0].to_string(),
            start: args[1]
                .parse()
                .map_err(|_| errors::DecodeError::InvalidFormat)?,
            end: args[2]
                .parse()
                .map_err(|_| errors::DecodeError::InvalidFormat)?,
        }),
        ("XADD", _args) if _args >= 4 => {
            let stream_key = args[0].to_string();
            let id = args[1].to_string();
            let key_values = args[2..].iter().map(|item| item.to_string()).collect();

            CommandType::Stream(StreamCommand::Xadd {
                stream_key,
                id,
                key_values,
            })
        }
        ("XRANGE", 3) => CommandType::Stream(StreamCommand::Xrange {
            stream_key: args[0].to_string(),
            start: args[1].to_string(),
            end: args[2].to_string(),
        }),
        ("XREAD", _args_count) if _args_count >= 3 && args[0].to_uppercase() == "STREAMS" => {
            let args = args[1..].to_vec();

            if !args.len().is_multiple_of(2) {
                return Err(errors::DecodeError::InvalidArrayLength);
            }
            let midpoint = args.len() / 2;
            let stream_key_id_pairs = args[..midpoint]
                .iter()
                .zip(args[midpoint..].iter())
                .map(|(key, id)| (key.to_string(), id.to_string()))
                .collect();

            CommandType::Stream(StreamCommand::Xread {
                stream_key_id_pairs,
                blocking_timeout: None,
            })
        }
        ("XREAD", _args_count)
            if _args_count >= 3
                && args[0].to_uppercase() == "BLOCK"
                && args[2].to_uppercase() == "STREAMS" =>
        {
            let timeout: u64 = args[1]
                .parse()
                .map_err(|_| errors::DecodeError::InvalidFormat)?;

            let args = args[3..].to_vec();

            if !args.len().is_multiple_of(2) {
                return Err(errors::DecodeError::InvalidArrayLength);
            }

            let midpoint = args.len() / 2;
            let stream_key_id_pairs = args[..midpoint]
                .iter()
                .zip(args[midpoint..].iter())
                .map(|(key, id)| (key.to_string(), id.to_string()))
                .collect();

            CommandType::Stream(StreamCommand::Xread {
                stream_key_id_pairs,
                blocking_timeout: Some(timeout),
            })
        }
        _ => return Err(errors::DecodeError::UnknownOrInvalidCommand),
    };
    Ok(command)
}
