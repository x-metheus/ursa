fn main() {
    embuild::espidf::sysenv::output();
    slint_build::compile_with_config(
        "../client/ui/app.slint",
        slint_build::CompilerConfiguration::new()
            .embed_resources(slint_build::EmbedResourcesKind::EmbedForSoftwareRenderer),
    )
    .unwrap();
    println!("cargo:rerun-if-changed=../client/ui/app.slint");
}
