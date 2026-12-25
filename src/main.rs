#![allow(unused_imports)]
use std::{
    borrow::Cow,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    thread,
};

use crate::Command::Ping;

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(_stream) => {
                println!("accepted new connection");
                thread::spawn(|| handle_connection(_stream));
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn handle_connection(mut stream: TcpStream) {
    let mut buf = [0; 1024];
    loop {
        let bytes_read = stream.read(&mut buf).expect("Failed to read");

        if bytes_read == 0 {
            break;
        }

        let received_bytes = &buf[..bytes_read].to_vec();
        let message = String::from_utf8_lossy(received_bytes);

        let command = resp_decode(message.to_string()).expect("Error: while decoding");

        let response: String = match command {
            Command::Ping => "+PONG\r\n".to_string(),
            Command::Echo(message) => {
                let len = message.len();
                format!("${len}\r\n{message}\r\n")
            }
        };

        println!("message: {message:#?}");
        println!("response: {response:#?}");
        stream.write_all(response.as_bytes()).unwrap();
    }
}

enum Command {
    Ping,
    Echo(String),
}

fn resp_decode(input: String) -> Option<Command> {
    let mut input = input.split("\r\n");

    let array_size: usize = input.next().unwrap().replace("*", "").parse().unwrap();
    println!("array_size: {array_size:#?}");

    if array_size == 0 {
        panic!("empty array");
    }

    let mut array: Vec<(usize, &str)> = Vec::new();

    for _ in 0..array_size {
        let len = input.next().unwrap().replace("$", "").parse().unwrap();
        println!("len: {len:#?}");
        let item = input.next().unwrap();
        println!("item: {item:#?}");

        array.push((len, item));
    }

    let (_, raw_command) = array[0];

    let command = match raw_command {
        "ECHO" => {
            let (_, message) = array[1];
            Command::Echo(message.to_string())
        }
        "PING" => Command::Ping,
        _ => return None,
    };
    Some(command)
}
