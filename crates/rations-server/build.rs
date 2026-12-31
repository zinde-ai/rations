//! Links the jemalloc defaults into the server executable.

fn main() {
    println!("cargo:rerun-if-changed=src/allocator_config.c");
    if std::env::var_os("CARGO_CFG_UNIX").is_some() {
        let objects = cc::Build::new()
            .file("src/allocator_config.c")
            .compile_intermediates();
        for object in objects {
            println!(
                "cargo:rustc-link-arg-bin=rations-server={}",
                object.display()
            );
        }
    }
}
