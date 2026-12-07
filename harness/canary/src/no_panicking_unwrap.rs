pub fn first(bytes: &[u8]) -> u8 {
    bytes.first().copied().unwrap()
}

pub fn second(bytes: &[u8]) -> u8 {
    bytes.get(1).copied().expect("two bytes")
}

pub fn at(bytes: &[u8], i: usize) -> u8 {
    bytes[i]
}

pub fn refuse() {
    panic!("refused");
}

pub fn later() {
    todo!()
}

pub fn never() {
    unimplemented!()
}

pub fn narrow(x: u64) -> u8 {
    x as u8
}
