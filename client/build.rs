fn main() {
    if std::env::var_os("CARGO_FEATURE_UI").is_some() {
        slint_build::compile("ui/app.slint").expect("compile ui/app.slint");
    }
}
