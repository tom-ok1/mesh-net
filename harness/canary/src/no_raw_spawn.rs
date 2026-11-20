pub fn thread() {
    let _handle = std::thread::spawn(|| {});
}

pub fn task() {
    drop(tokio::spawn(async {}));
}

pub fn joinset_task(set: &mut tokio::task::JoinSet<()>) {
    drop(set.spawn(async {}));
}
