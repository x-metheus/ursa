use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

pub fn library_paths() -> HashMap<String, PathBuf> {
    let directory = PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR")).join("face-skin");
    fs::create_dir_all(&directory).expect("create face skin directory");
    let mut library = String::from(
        "export global FaceSkin {\n    // shortcut: cache 33 contour poses, increase resolution if one-pixel steps become visible.\n    public pure function body(morph: float) -> image {\n        return ",
    );
    for index in 0..33 {
        let morph = (index as f64 - 16.0) / 16.0;
        let path = format!(
            "M 120 {crown} C 104 {crown} 90 {brow} 78 {join} \
             C 75 {ear_inner} 62 {ear} 44 {ear} \
             C 21 {ear} 12 {ear_outer} 18 {ear_base} \
             C 21 {ear_lower} 27 61 32 67 \
             C 13 84 4 106 4 130 \
             C 4 {cheek} 46 {bottom} 120 {bottom} \
             C 194 {bottom} 236 {cheek} 236 130 \
             C 236 106 227 84 208 67 \
             C 213 61 219 {ear_lower} 222 {ear_base} \
             C 228 {ear_outer} 219 {ear} 196 {ear} \
             C 178 {ear} 165 {ear_inner} 162 {join} \
             C 150 {brow} 136 {crown} 120 {crown} Z",
            crown = 27.0 + 4.0 * morph,
            brow = 30.0 + 3.0 * morph,
            join = 36.0 + 2.0 * morph,
            ear_inner = 13.0 + 8.0 * morph,
            ear = 8.0 * morph,
            ear_outer = 18.0 + 5.0 * morph,
            ear_base = 42.0 + 2.0 * morph,
            ear_lower = 52.0 + morph,
            cheek = 164.0 - 6.0 * morph,
            bottom = 184.0 - 6.0 * morph,
        );
        let name = format!("bear-{index:02}.svg");
        let svg = format!(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"240\" height=\"200\" viewBox=\"0 -8 240 200\"><path fill=\"white\" d=\"{path}\"/></svg>"
        );
        fs::write(directory.join(&name), svg).expect("write cached face contour");
        if index < 32 {
            let boundary = (index as f64 - 15.5) / 16.0;
            library.push_str(&format!(
                "morph < {boundary} ? @image-url(\"{name}\") :\n            "
            ));
        } else {
            library.push_str(&format!("@image-url(\"{name}\");\n    }}\n}}\n"));
        }
    }
    let entry = directory.join("face-skin.slint");
    fs::write(&entry, library).expect("write face skin library");
    HashMap::from([("face-skin".into(), entry)])
}
