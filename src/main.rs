#![allow(unused_imports)]
use std::{
    collections::HashMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
};

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    let store = Arc::new(Mutex::new(HashMap::<String, String>::new()));

    for stream in listener.incoming() {
        let store_clone = Arc::clone(&store);
        match stream {
            Ok(_stream) => {
                println!("accepted new connection");
                thread::spawn(|| handle_connection(_stream, store_clone));
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn handle_connection(mut stream: TcpStream, store: Arc<Mutex<HashMap<String, String>>>) {
    let mut buf = [0; 1024];
    loop {
        let bytes_read = stream.read(&mut buf).expect("Failed to read");

        if bytes_read == 0 {
            break;
        }

        let message = String::from_utf8_lossy(&buf[..bytes_read]);

        let command = resp_decode(&message).expect("Error: while decoding");

        let response: String = match command {
            Command::Ping => resp_encode::simple_string("PONG"),
            Command::Get(key) => match store.lock().unwrap().get(&key) {
                Some(v) => resp_encode::bulk_string(v),
                None => resp_encode::null(),
            },
            Command::Set(key, value) => {
                store.lock().unwrap().insert(key, value);
                resp_encode::simple_string("OK")
            }
            Command::Echo(message) => resp_encode::bulk_string(&message),
        };

        println!("message: {message:#?}");
        println!("response: {response:#?}");
        stream.write_all(response.as_bytes()).unwrap();
    }
}

mod resp_encode {
    use std::str::FromStr;

    pub(crate) fn simple_string(s: &str) -> String {
        format!("+{s}\r\n").to_string()
    }

    pub(crate) fn bulk_string(s: &str) -> String {
        format!("${}\r\n{}\r\n", s.len(), s).to_string()
    }
    pub(crate) fn null() -> String {
        String::from("$-1\r\n")
    }
}

enum Command {
    Ping,
    Echo(String),
    Set(String, String),
    Get(String),
}

fn resp_decode(input: &str) -> Option<Command> {
    let mut input = input.split("\r\n");

    let array_size: usize = input.next().unwrap().replace("*", "").parse().unwrap();
    println!("array_size: {array_size:#?}");

    if array_size == 0 {
        return None;
    }

    let (Some(_), Some(raw_command)) = (input.next(), input.next()) else {
        return None;
    };

    let mut args: Vec<(usize, &str)> = Vec::new();
    while let (Some(len), Some(arg)) = (input.next(), input.next()) {
        let len = len.strip_prefix('$').unwrap().parse().unwrap();
        args.push((len, arg));
    }

    if array_size - 1 != args.len() {
        panic!("Mismatched len array {array_size}!={}", args.len());
    }

    // should be refactor with error handling, will rely on panic for now
    let command = match raw_command {
        "SET" => Command::Set(args[0].1.to_string(), args[1].1.to_string()),
        "GET" => Command::Get(args[0].1.to_string()),
        "ECHO" => Command::Echo(args[0].1.to_string()),
        "PING" => Command::Ping,
        _ => return None,
    };
    Some(command)
}
