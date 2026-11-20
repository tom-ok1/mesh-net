pub fn block() {
    std::thread::sleep(std::time::Duration::ZERO);
}

pub async fn wait() {
    tokio::time::sleep(std::time::Duration::ZERO).await;
}

pub async fn wait_until(deadline: tokio::time::Instant) {
    tokio::time::sleep_until(deadline).await;
}
