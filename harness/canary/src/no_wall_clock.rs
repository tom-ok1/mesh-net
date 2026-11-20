pub fn monotonic() -> std::time::Instant {
    std::time::Instant::now()
}

pub fn wall() -> std::time::SystemTime {
    std::time::SystemTime::now()
}
