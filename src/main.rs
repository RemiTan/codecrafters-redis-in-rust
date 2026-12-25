#![allow(unused_imports)]
use std::{
    borrow::Cow,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    thread,
};

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    // let (sender, receiver) = mpsc::channel();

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
        println!("received {} bytes", bytes_read);
        println!("data: {:?}", &buf[..bytes_read]);

        let received_bytes = &buf[..bytes_read].to_vec();

        let message = String::from_utf8_lossy(received_bytes);

        let response = match message {
            Cow::Borrowed("*1\r\n$4\r\nPING\r\n") => {
                println!("matched");
                "+PONG\r\n"
            }
            _ => {
                println!("unmatched");
                ""
            }
        };

        println!("message: {message:#?}");
        println!("response: {response:#?}");
        stream.write_all(response.as_bytes()).unwrap();
    }
}
