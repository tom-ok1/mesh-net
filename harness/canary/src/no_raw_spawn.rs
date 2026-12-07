pub fn thread() {
    let _handle = std::thread::spawn(|| {});
}

pub fn task() {
    drop(tokio::spawn(async {}));
}

pub fn joinset_task(set: &mut tokio::task::JoinSet<()>) {
    drop(set.spawn(async {}));
}

pub fn named_thread() -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new().spawn(|| {})
}

pub fn blocking_task() {
    drop(tokio::task::spawn_blocking(|| {}));
}

pub fn local_task() {
    drop(tokio::task::spawn_local(async {}));
}
