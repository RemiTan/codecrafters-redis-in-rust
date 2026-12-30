use crate::{
    commands::{CommandType, resp::encode::integer},
    errors::CommandExecutionError,
};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

impl RedisState {
    pub(crate) fn new() -> Self {
        RedisState {
            store: Store::new(),
            blpop_queue: HashMap::new(),
        }
    }
}

pub(crate) struct RedisState {
    pub(crate) store: Store,
    pub(crate) blpop_queue: HashMap<String, VecDeque<usize>>,
}

pub(crate) struct Client {
    pub(crate) id: usize,
    transaction_command_queue: Option<VecDeque<CommandType>>,
    watch_keys: Option<VecDeque<(String, Option<StoredValue>)>>,
}

impl Client {
    pub(crate) fn build(id: usize) -> Self {
        Self {
            id,
            transaction_command_queue: None,
            watch_keys: None,
        }
    }

    pub(crate) fn is_in_transaction(&self) -> bool {
        self.transaction_command_queue.is_some()
    }

    pub(crate) fn start_transaction(&mut self) {
        self.transaction_command_queue = Some(VecDeque::new());
    }

    pub(crate) fn flush_out_transaction(&mut self) -> VecDeque<CommandType> {
        if !self.is_in_transaction() {
            panic!("Should be in transaction");
        }
        self.transaction_command_queue.take().unwrap()
    }

    pub(crate) fn push_command(&mut self, command: CommandType) {
        match &mut self.transaction_command_queue {
            Some(queue) => queue.push_back(command),
            None => panic!("Should be in transaction"),
        }
    }

    pub(crate) fn is_watch_keys_empty(&self) -> bool {
        self.watch_keys.is_none()
    }

    pub(crate) fn add_key_to_watch(&mut self, key: String, value: Option<StoredValue>) {
        if self.is_watch_keys_empty() {
            self.watch_keys = Some(VecDeque::new());
        }

        if let Some(watch_keys) = &mut self.watch_keys {
            watch_keys.push_back((key, value));
        }
    }

    pub(crate) fn flush_out_watch_keys(&mut self) -> VecDeque<(String, Option<StoredValue>)> {
        if self.is_watch_keys_empty() {
            panic!("watch_keys should not be empty");
        }

        self.watch_keys.take().unwrap()
    }
}

type Events = VecDeque<(String, VecDeque<String>)>;

#[derive(Debug)]
pub struct Store {
    hash_map: HashMap<String, StoredValue>,
}

impl Store {
    fn new() -> Self {
        Self {
            hash_map: HashMap::new(),
        }
    }

    pub(crate) fn get_mut_stream(
        &mut self,
        key: &str,
    ) -> Result<&mut Events, CommandExecutionError> {
        let stored_value = self
            .hash_map
            .entry(key.to_string())
            .or_insert_with(|| StoredValue::new(ValueType::Stream(VecDeque::new()), None));

        match &mut stored_value.value {
            ValueType::Stream(events) => Ok(events),
            _ => Err(CommandExecutionError::WrongType),
        }
    }

    pub(crate) fn get_stream(&self, key: &str) -> Result<Option<&Events>, CommandExecutionError> {
        let stored_value = match self.hash_map.get(key) {
            Some(value) => value,
            None => return Ok(None),
        };
        match &stored_value.value {
            ValueType::Stream(events) => Ok(Some(events)),
            _ => Err(CommandExecutionError::WrongType),
        }
    }

    pub(crate) fn get_mut_list(
        &mut self,
        key: &str,
    ) -> Result<&mut VecDeque<String>, CommandExecutionError> {
        let stored_value = self
            .hash_map
            .entry(key.to_string())
            .or_insert_with(|| StoredValue::new(ValueType::List(VecDeque::new()), None));
        match &mut stored_value.value {
            ValueType::List(list) => Ok(list),
            _ => Err(CommandExecutionError::WrongType),
        }
    }

    pub(crate) fn get_list(
        &self,
        key: &str,
    ) -> Result<Option<&VecDeque<String>>, CommandExecutionError> {
        let stored_value = match self.hash_map.get(key) {
            Some(value) => value,
            None => return Ok(None),
        };
        match &stored_value.value {
            ValueType::List(list) => Ok(Some(list)),
            _ => Err(CommandExecutionError::WrongType),
        }
    }

    pub(crate) fn set(
        &mut self,
        key: String,
        value: String,
        timeout: Option<u64>,
    ) -> Result<(), CommandExecutionError> {
        self.hash_map
            .insert(key, StoredValue::new(ValueType::String(value), timeout));

        Ok(())
    }

    pub(crate) fn incr(&mut self, key: &str) -> Result<String, CommandExecutionError> {
        let stored_value = self
            .hash_map
            .entry(key.to_string())
            .or_insert_with(|| StoredValue::new(ValueType::String("0".to_string()), None));

        match &mut stored_value.value {
            ValueType::String(s) => {
                let integer = s
                    .parse::<i64>()
                    .map_err(|_| CommandExecutionError::InvalidInteger)?
                    + 1;
                stored_value.value = ValueType::String(integer.to_string());
                Ok(integer.to_string())
            }
            _ => Err(CommandExecutionError::WrongType),
        }
    }

    pub(crate) fn get(&mut self, key: &str) -> Result<Option<String>, CommandExecutionError> {
        let value = match self.hash_map.get(key) {
            Some(value) if value.has_expired() => {
                self.hash_map.remove(key);
                None
            }
            Some(value) => match &value.value {
                ValueType::String(s) => Some(s.to_string()),
                _ => return Err(CommandExecutionError::WrongType),
            },

            None => None,
        };

        Ok(value)
    }

    pub(crate) fn get_value_type(&mut self, key: &str) -> &str {
        match self.hash_map.get(key) {
            Some(value) if value.has_expired() => {
                self.hash_map.remove(key);
                "none"
            }
            Some(value) => match &value.value {
                ValueType::String(_) => "string",
                ValueType::List(_) => "list",
                ValueType::Stream(_) => "stream",
            },

            None => "none",
        }
    }
    pub(crate) fn get_stored_value(
        &self,
        key: &str,
    ) -> Result<Option<&StoredValue>, CommandExecutionError> {
        match self.hash_map.get(key) {
            Some(stored_value) => Ok(Some(stored_value)),
            None => Ok(None),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct StoredValue {
    value: ValueType,
    expire_at: Option<Instant>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ValueType {
    String(String),
    List(VecDeque<String>),
    Stream(Events),
}

impl StoredValue {
    pub fn new(value: ValueType, timeout: Option<u64>) -> Self {
        let expire_at: Option<Instant> = timeout.map(|v| Instant::now() + Duration::from_millis(v));
        Self { value, expire_at }
    }

    pub fn has_expired(&self) -> bool {
        self.expire_at
            .is_some_and(|expire_at| expire_at <= Instant::now())
    }
}
