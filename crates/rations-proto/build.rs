//! Compiles `proto/rations/v1/rations.proto` with a vendored `protoc`, so building needs no
//! protobuf compiler on the machine.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    std::env::set_var("PROTOC", protoc);
    println!("cargo:rerun-if-changed=proto/rations/v1/rations.proto");
    tonic_prost_build::compile_protos("proto/rations/v1/rations.proto")?;
    Ok(())
}
