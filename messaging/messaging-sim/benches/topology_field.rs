#[path = "../tests/field/main.rs"]
mod field;

mod benchmark {
    use super::field::{self, Case, Pattern, comparison::Purpose};
    use proptest::prelude::*;

    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    fn compare(label: &str, case: Case) -> Result {
        let second = u64::from(case.seed == 0);
        field::compare_case(Purpose::Benchmark, label, case, &[case.seed, second])
    }

    macro_rules! flight {
        ($name:ident, $pattern:ident) => {
            #[test]
            fn $name() -> Result {
                compare(stringify!($pattern), Case::field(Pattern::$pattern, 87))
            }
        };
    }
    flight!(waypoint, Waypoint);
    flight!(scan, Scan);
    flight!(deploy, Deploy);
    flight!(groups, Groups);
    flight!(correlated, Correlated);
    flight!(failure, Failure);

    #[test]
    fn sparse() -> Result {
        compare("Sparse200", field::sparse())
    }

    proptest! {
        #![proptest_config(ProptestConfig{cases:6,rng_seed:proptest::test_runner::RngSeed::Fixed(8719),max_shrink_iters:24,..ProptestConfig::default()})]
        #[test]
        fn generated(c in field::scenario()) {
            let result = compare(&format!("Generated-{c:?}"), c);
            prop_assert!(result.is_ok(),"{c:?} {result:?}");
        }
    }
}
