fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // Setting env vars in build scripts requires unsafe in Rust 2024.
    unsafe {
        std::env::set_var("PROTOC", protoc);
    }

    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &["proto/feature.proto", "proto/source_feature.proto"],
            &["proto"],
        )?;
    Ok(())
}
