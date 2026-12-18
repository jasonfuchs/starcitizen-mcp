fn main() -> Result<(), Box<dyn std::error::Error>> {
    let files = [
        "proto/sc/game/telemetry/v1/types.proto",
        "proto/sc/game/telemetry/v1/api.proto",
    ];

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .type_attribute(".", "#[derive(serde::Serialize)]")
        .compile_protos(&files, &["proto"])?;

    for file in files {
        println!("cargo:rerun-if-changed={file}");
    }
    Ok(())
}
