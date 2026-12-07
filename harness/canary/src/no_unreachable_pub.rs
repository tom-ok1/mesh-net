mod inner {
    pub fn hidden() -> u8 {
        1
    }
}

pub fn visible() -> u8 {
    inner::hidden()
}
