//! Prints the path of the `protoc` this crate builds with, so `make go-client-proto` can run
//! the same compiler for the Go code without a protobuf compiler installed on the machine.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("{}", protoc_bin_vendored::protoc_bin_path()?.display());
    Ok(())
}
