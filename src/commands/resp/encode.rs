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

pub(crate) fn exec_array<'a>(values: impl ExactSizeIterator<Item = &'a String>) -> String {
    let mut output = format!("*{}\r\n", values.len());
    for value in values {
        output += value
    }
    output
}

pub(crate) fn stream<'a>(events: impl Iterator<Item = &'a (String, VecDeque<String>)>) -> String {
    let mut output = String::new();
    let mut event_count = 0;
    for event in events {
        output += &format!(
            "*2\r\n{}{}",
            self::bulk_string(&event.0),
            self::array(event.1.iter())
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
        self::bulk_string(stream_key),
        self::stream(events)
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
