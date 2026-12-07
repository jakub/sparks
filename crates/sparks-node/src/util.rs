use std::sync::{Mutex, MutexGuard, PoisonError};

pub fn now_unix_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub fn event_id() -> String {
    sparks_proto::new_uuid_v7().to_string()
}
