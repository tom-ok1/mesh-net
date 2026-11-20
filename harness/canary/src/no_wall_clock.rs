pub fn monotonic() -> std::time::Instant {
    std::time::Instant::now()
}

pub fn wall() -> std::time::SystemTime {
    std::time::SystemTime::now()
}

pub fn since(start: std::time::Instant) -> std::time::Duration {
    start.elapsed()
}

pub fn tokio_monotonic() -> tokio::time::Instant {
    tokio::time::Instant::now()
}

pub fn age(t: std::time::SystemTime) -> Option<std::time::Duration> {
    t.elapsed().ok()
}
