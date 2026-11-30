use std::env::var_os;
use std::fs::remove_file;
use std::os::unix::fs::symlink;
use std::path::PathBuf;

use prost_build::Config;
use prost_types::DescriptorProto;
use prost_types::field_descriptor_proto::Label;

fn main() {
    let project = PathBuf::from(var_os("CARGO_MANIFEST_DIR").unwrap()).join("../..");
    let proto = project.join("proto");
    let schema = proto.join("proton.drive.sdk.proto");
    println!("cargo:rerun-if-changed={}", schema.display());
    let mut config = Config::new();
    config.enable_type_names();
    let mut descriptors = config
        .load_fds(&[schema], &[proto])
        .expect("could not read the Proton Drive message schema");

    // Prost does not yet recognize edition 2023. The pinned schema uses its
    // default explicit field presence and packed encoding for repeated scalars.
    for file in &mut descriptors.file {
        if file.name() == "proton.drive.sdk.proto" && file.syntax() == "editions" {
            file.syntax = Some("proto3".into());
            for message in &mut file.message_type {
                preserve_field_presence(message);
            }
        }
    }
    config
        .compile_fds(descriptors)
        .expect("could not generate the Proton Drive message types");

    let output = PathBuf::from(var_os("OUT_DIR").unwrap());
    for name in [
        "libproton_drive_sdk.so",
        "libproton_crypto.so",
        "libe_sqlite3.so",
    ] {
        let source = project.join("vendor/lib").join(name);
        let destination = output.join(name);
        println!("cargo:rerun-if-changed={}", source.display());
        if destination.is_symlink() {
            remove_file(&destination).unwrap();
        }
        if source.is_file() {
            symlink(source, destination).unwrap();
        }
    }

    println!("cargo:rustc-link-search=native={}", output.display());
    println!("cargo:rustc-link-lib=dylib=proton_drive_sdk");
}

fn preserve_field_presence(message: &mut DescriptorProto) {
    for field in &mut message.field {
        if field.label() == Label::Optional && field.oneof_index.is_none() {
            field.proto3_optional = Some(true);
        }
    }
    for child in &mut message.nested_type {
        preserve_field_presence(child);
    }
}
