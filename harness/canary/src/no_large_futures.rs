async fn big() -> u8 {
    let buf = [0u8; 20_000];
    tokio::task::yield_now().await;
    buf.iter().copied().max().unwrap_or_default()
}

pub async fn awaits_big() -> u8 {
    big().await
}
