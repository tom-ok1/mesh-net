pub fn thread() {
    let _handle = std::thread::spawn(|| {});
}

pub fn task() {
    drop(tokio::spawn(async {}));
}
