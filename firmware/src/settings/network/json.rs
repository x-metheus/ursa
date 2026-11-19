//! 管理接口共用的 JSON 片段。
//!
//! 扫描列表、已保存网络和服务端设置都往同一个响应体里写字符串，转义规则
//! 只有这一份。

/// 写一个 JSON 字符串；`None` 写成 `null`。
///
/// 引号、反斜杠、换行、回车、制表和其余控制字符按 JSON 规则转义。
pub(crate) fn push_json_string(out: &mut String, value: Option<&str>) {
    let Some(value) = value else {
        out.push_str("null");
        return;
    };
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            ch if (ch as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", ch as u32));
            }
            ch => out.push(ch),
        }
    }
    out.push('"');
}
