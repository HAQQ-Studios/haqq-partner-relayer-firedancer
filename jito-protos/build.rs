use std::path::Path;

use tonic_build::configure;

fn main() {
    const PROTOC_ENVAR: &str = "PROTOC";
    const PROTOC_INCLUDE_ENVAR: &str = "PROTOC_INCLUDE";

    let has_system_protoc = std::env::var_os(PROTOC_ENVAR)
        .filter(|v| !v.is_empty())
        .is_some();
    if !has_system_protoc {
        #[cfg(not(windows))]
        std::env::set_var(PROTOC_ENVAR, protobuf_src::protoc());
    }
    if std::env::var_os(PROTOC_INCLUDE_ENVAR)
        .filter(|v| !v.is_empty())
        .is_none()
    {
        if has_system_protoc && Path::new("/usr/include/google/protobuf/timestamp.proto").exists() {
            std::env::set_var(PROTOC_INCLUDE_ENVAR, "/usr/include");
        } else {
            #[cfg(not(windows))]
            std::env::set_var(PROTOC_INCLUDE_ENVAR, protobuf_src::include());
        }
    }

    configure()
        .compile(
            &[
                "protos/auth.proto",
                "protos/block_engine.proto",
                "protos/bundle.proto",
                "protos/packet.proto",
                "protos/shared.proto",
                "../protos/haqq.proto",
            ],
            &["protos", "../protos"],
        )
        .unwrap();
}
