use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

#[path = "ui/face_skin_build.rs"]
mod face_skin_build;

fn main() {
    slint_build::compile_with_config(
        "ui/app.slint",
        slint_build::CompilerConfiguration::new()
            .with_library_paths(face_skin_build::library_paths())
            .embed_resources(slint_build::EmbedResourcesKind::EmbedForSoftwareRenderer),
    )
    .expect("compile ui/app.slint");
    println!("cargo:rerun-if-changed=ui");

    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("espidf") {
        embuild::espidf::sysenv::output();
        web_assets();
    }
}

/// 前端构建产物在 `../web/dist`。这里把它编成一张资源表，运行期按固定大小缓冲
/// 从 Flash 发送。构建期压缩由 `web/` 的构建脚本产出 `.gz`，设备端不解压。
fn web_assets() {
    let dist = Path::new("../web/dist");
    println!("cargo:rerun-if-changed=../web/dist");

    let out_dir = PathBuf::from(std::env::var("OUT_DIR").expect("OUT_DIR"));
    let mut files = BTreeMap::new();
    assert!(
        dist.join("index.html").is_file(),
        "管理页资源缺失：先运行 npm --prefix web ci && npm --prefix web run build"
    );
    walk(dist, dist, &mut files);

    let mut table = String::new();
    table.push_str("/// 随固件提供的静态资源表，由 `web/dist` 生成。\n");
    table.push_str("pub static ASSETS: &[Asset] = &[\n");
    for (relative, path) in &files {
        // `.gz` 是同一个路径的预压缩副本：路由仍按原路径注册，发送压缩字节。
        // 路由带前导 `/`，和 `assets::find` 的比较对象一致。
        let (route, send, compressed) = match relative.strip_suffix(".gz") {
            Some(plain) => (format!("/{plain}"), path, true),
            None => {
                // 有预压缩副本时只编压缩那一份，省的 Flash 装两遍。
                if files.contains_key(&format!("{relative}.gz")) {
                    continue;
                }
                (format!("/{relative}"), path, false)
            }
        };
        table.push_str(&format!(
            "    Asset {{ path: {route:?}, bytes: include_bytes!({:?}), content_type: {mime:?}, compressed: {compressed} }},\n",
            include_path(send),
            mime = content_type(&route),
        ));
    }
    table.push_str("];\n");
    fs::write(out_dir.join("assets.rs"), table).expect("assets.rs");
}

fn walk(root: &Path, dir: &Path, files: &mut BTreeMap<String, PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            walk(root, &path, files);
            continue;
        }
        let Ok(relative) = path.strip_prefix(root) else {
            continue;
        };
        let relative = relative.to_string_lossy().replace('\\', "/");
        files.insert(relative, path);
    }
}

fn include_path(path: &Path) -> String {
    fs::canonicalize(path)
        .expect("管理页资源路径")
        .to_string_lossy()
        .into_owned()
}

fn content_type(path: &str) -> &'static str {
    match path.rsplit('.').next().unwrap_or_default() {
        "html" => "text/html; charset=utf-8",
        "js" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}
