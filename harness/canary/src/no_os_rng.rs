use rand::Rng as _;

pub fn roll() -> u8 {
    rand::rng().random()
}

#[expect(
    deprecated,
    reason = "canary: rand 0.9 keeps thread_rng as a deprecated alias"
)]
pub fn roll_thread() -> u8 {
    rand::thread_rng().random()
}

pub fn draw() -> u8 {
    rand::random()
}

pub fn os_bytes(buf: &mut [u8]) -> Result<(), getrandom::Error> {
    getrandom::fill(buf)
}

pub fn os_bytes_uninit(
    buf: &mut [std::mem::MaybeUninit<u8>],
) -> Result<&mut [u8], getrandom::Error> {
    getrandom::fill_uninit(buf)
}

pub fn os_u32() -> Result<u32, getrandom::Error> {
    getrandom::u32()
}

pub fn os_u64() -> Result<u64, getrandom::Error> {
    getrandom::u64()
}
