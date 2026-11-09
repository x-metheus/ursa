mod face_skin_build;

#[cfg(feature = "ui")]
fn main() {
    if std::env::var_os("CARGO_FEATURE_UI").is_some() {
        slint_build::compile_with_config(
            "ui/app.slint",
            slint_build::CompilerConfiguration::new()
                .with_library_paths(face_skin_build::library_paths())
                .embed_resources(slint_build::EmbedResourcesKind::EmbedForSoftwareRenderer),
        )
        .expect("compile ui/app.slint");
        println!("cargo:rerun-if-changed=face_skin_build.rs");
    }
}

#[cfg(not(feature = "ui"))]
fn main() {}
