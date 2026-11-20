pub fn first(bytes: &[u8]) -> u8 {
    bytes.first().copied().unwrap()
}

pub fn at(bytes: &[u8], i: usize) -> u8 {
    bytes[i]
}

pub fn narrow(x: u64) -> u8 {
    x as u8
}
