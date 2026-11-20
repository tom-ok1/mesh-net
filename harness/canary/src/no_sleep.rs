pub fn block() {
    std::thread::sleep(std::time::Duration::ZERO);
}

pub async fn wait() {
    tokio::time::sleep(std::time::Duration::ZERO).await;
}
