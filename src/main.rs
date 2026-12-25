#![allow(unused_imports)]
use std::{
    io::{Read, Write},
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
    let mut response = "";
    let mut buf = [0; 1024];
    let n = stream.read(&mut buf).expect("Failed to read");
    println!("received {} bytes", n);
    println!("data: {:?}", &buf[..n]);
    // for line in buf_reader.lines() {
    //     println!("line: {line:#?}");
    //
    //     let line = line.unwrap();
    //
    //     response = match line.as_str() {
    //         "PING" => {
    //             println!("matched");
    //             "+PONG\r\n"
    //         }
    //         _ => {
    //             println!("unmatched");
    //             ""
    //         }
    //     };
    //
    //     if !response.is_empty() {
    //         break;
    //     }
    // }

    println!("response: {response:#?}");
    stream.write_all(response.as_bytes()).unwrap();
}
