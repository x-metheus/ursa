//! The server binary with no operator configuration.

use std::process::Command;

const REQUIRED: &[&str] = &[
    "URSA_TRANSCRIBE_BASE_URL",
    "URSA_TRANSCRIBE_API_KEY",
    "URSA_TRANSCRIBE_MODEL",
    "URSA_TEXT_BASE_URL",
    "URSA_TEXT_API_KEY",
    "URSA_TEXT_MODEL",
    "URSA_SYNTHESIZE_BASE_URL",
    "URSA_SYNTHESIZE_API_KEY",
    "URSA_SYNTHESIZE_MODEL",
    "URSA_EMBED_BASE_URL",
    "URSA_EMBED_API_KEY",
    "URSA_EMBED_MODEL",
];

#[test]
fn empty_environment_exits_with_missing_configuration() {
    let bin = env!("CARGO_BIN_EXE_server");
    let output = Command::new(bin)
        .env_clear()
        .output()
        .expect("run the server binary");
    assert!(
        !output.status.success(),
        "empty environment should exit non-zero, got {:?}",
        output.status
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("missing configuration"),
        "stderr should mention the missing configuration, got: {stderr}"
    );
    for name in REQUIRED {
        assert!(
            stderr.contains(name),
            "stderr should name {name}, got: {stderr}"
        );
    }
}
