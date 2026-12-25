#![allow(unused_imports)]
use std::{
    io::{BufReader, prelude::*},
    net::{TcpListener, TcpStream},
};

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(_stream) => {
                println!("accepted new connection");
                handle_connection(_stream);
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

fn handle_connection(mut stream: TcpStream) {
    let buf_reader = BufReader::new(&stream);
    println!("buf_reader: {buf_reader:#?}");
    for line in buf_reader.lines() {
        println!("line: {line:#?}");
    }
    let request_line = String::new();

    println!("request_line: {request_line}");

    let mut args = request_line.split(" ");

    let (Some(_), Some(_), Some(command), None) =
        (args.next(), args.next(), args.next(), args.next())
    else {
        panic!("test")
    };

    let response = match command {
        "PING" => "+PONG\r\n",
        _ => "unknown command",
    };

    stream.write_all(response.as_bytes()).unwrap();
}
