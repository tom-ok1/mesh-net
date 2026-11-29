//! Generates the client and server stubs of `proto/mesh/v1/mesh.proto` with protox,
//! a protobuf compiler written in Rust, so no build needs `protoc` (docs/adr/0027).

use std::error::Error;

const PROTO: &str = "proto/mesh/v1/mesh.proto";

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rerun-if-changed=proto");
    let descriptors = protox::compile([PROTO], ["proto"])?;
    tonic_prost_build::configure()
        .build_transport(false)
        .compile_fds(descriptors)?;
    Ok(())
}
