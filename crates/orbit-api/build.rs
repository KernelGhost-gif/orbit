fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // SAFETY: Cargo runs build scripts in a single process before compilation.
    // Set PROTOC once, before protobuf generation starts any work.
    unsafe { std::env::set_var("PROTOC", protoc); }
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["../../proto/orbit.proto"], &["../../proto"])?;
    println!("cargo:rerun-if-changed=../../proto/orbit.proto");
    Ok(())
}
