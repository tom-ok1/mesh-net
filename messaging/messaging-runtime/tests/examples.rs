use messaging_runtime::random_run;

#[test]
fn each_random_run_differs_from_the_last() -> Result<(), getrandom::Error> {
    let a = random_run()?;
    let b = random_run()?;
    assert_ne!(a, b);
    Ok(())
}
