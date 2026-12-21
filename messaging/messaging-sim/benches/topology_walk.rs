#[path = "../tests/mobility.rs"]
mod mobility;

mod benchmark {
    use super::mobility;
    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn walk() -> Result {
        mobility::compare_walk(mobility::comparison::Purpose::Benchmark, &[0, 1])
    }
}
