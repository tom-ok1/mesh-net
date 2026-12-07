pub fn inspect(x: u8) -> u8 {
    dbg!(x)
}

pub fn say() {
    println!("out");
}

pub fn complain() {
    eprintln!("err");
}
