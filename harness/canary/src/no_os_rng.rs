use rand::RngExt as _;
use rand::rngs::{StdRng, SysRng, ThreadRng};

pub fn roll() -> u8 {
    rand::rng().random()
}

pub fn draw() -> u8 {
    rand::random()
}

pub fn draws() -> Vec<u8> {
    rand::random_iter().take(4).collect()
}

pub fn draw_in_range() -> u8 {
    rand::random_range(0..6)
}

pub fn coin() -> bool {
    rand::random_bool(0.5)
}

pub fn odds() -> bool {
    rand::random_ratio(1, 6)
}

pub fn fill_ambient(buf: &mut [u8]) {
    rand::fill(buf);
}

pub fn seeded_from_os() -> StdRng {
    rand::make_rng()
}

pub fn thread_rng() -> ThreadRng {
    ThreadRng::default()
}

pub fn sys_rng() -> SysRng {
    SysRng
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
