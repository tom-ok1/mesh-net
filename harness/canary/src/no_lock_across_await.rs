pub async fn held(lock: &std::sync::Mutex<u8>) {
    let guard = lock
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    tokio::task::yield_now().await;
    drop(guard);
}
