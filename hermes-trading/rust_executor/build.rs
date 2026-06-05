fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc_path = protoc_bin_vendored::protoc_bin_path().unwrap();
    std::env::set_var("PROTOC", protoc_path);

    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile(
            &["../proto/collector_data.proto", "../proto/executor_control.proto"],
            &["../proto"],
        )?;
    Ok(())
}
