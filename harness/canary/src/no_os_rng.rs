use rand::Rng as _;

pub fn roll() -> u8 {
    rand::rng().random()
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
