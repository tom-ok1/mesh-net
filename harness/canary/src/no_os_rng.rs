use rand::Rng as _;

pub fn roll() -> u8 {
    rand::rng().random()
}
