mod face_skin_build;

fn main() {
    slint_build::compile_with_config(
        "app.slint",
        slint_build::CompilerConfiguration::new()
            .with_library_paths(face_skin_build::library_paths())
            .embed_resources(slint_build::EmbedResourcesKind::EmbedForSoftwareRenderer),
    )
    .expect("compile app.slint");
    println!("cargo:rerun-if-changed=app.slint");
    println!("cargo:rerun-if-changed=face_skin_build.rs");
    println!("cargo:rerun-if-changed=fonts");
}
