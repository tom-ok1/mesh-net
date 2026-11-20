#[expect(clippy::needless_return)]
pub fn unexplained() -> u8 {
    return 1;
}
