use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Debug)]
pub(crate) struct StoredValue {
    pub(crate) value: ValueType,
    pub(crate) expire_at: Option<Instant>,
}

#[derive(Debug)]
pub(crate) enum ValueType {
    String(String),
    List(VecDeque<String>),
    Stream(VecDeque<(String, VecDeque<String>)>),
}

pub(crate) struct RedisState {
    pub(crate) store: HashMap<String, StoredValue>,
    pub(crate) blpop_queue: HashMap<String, VecDeque<usize>>,
}

impl RedisState {
    pub(crate) fn new() -> Self {
        RedisState {
            store: HashMap::new(),
            blpop_queue: HashMap::new(),
        }
    }
}
