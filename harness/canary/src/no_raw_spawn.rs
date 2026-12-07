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

pub fn joinset_blocking_task(set: &mut tokio::task::JoinSet<()>) {
    drop(set.spawn_blocking(|| {}));
}

pub fn localset_task(set: &tokio::task::LocalSet) {
    drop(set.spawn_local(async {}));
}

pub fn handle_task(handle: &tokio::runtime::Handle) {
    drop(handle.spawn(async {}));
}

pub fn handle_blocking_task(handle: &tokio::runtime::Handle) {
    drop(handle.spawn_blocking(|| {}));
}

pub fn runtime_task(runtime: &tokio::runtime::Runtime) {
    drop(runtime.spawn(async {}));
}

pub fn runtime_blocking_task(runtime: &tokio::runtime::Runtime) {
    drop(runtime.spawn_blocking(|| {}));
}

pub fn scoped_thread() {
    std::thread::scope(|scope| drop(scope.spawn(|| {})));
}
