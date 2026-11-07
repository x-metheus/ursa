//! Public CLI boundary: deletion must not escape the explicitly marked experiment.
use std::fs;
use std::process::Command;

#[test]
fn deletion_removes_experiment_derivatives_but_refuses_unrelated_materials() {
    let root = std::env::temp_dir().join(format!("ursa-delete-test-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let experiment = root.join("experiment");
    fs::create_dir(&experiment).unwrap();
    fs::write(experiment.join("important.txt"), "unrelated").unwrap();
    let delete = || {
        Command::new(env!("CARGO_BIN_EXE_voice-samples"))
            .current_dir(&root)
            .arg("delete")
            .arg("experiment")
            .status()
            .unwrap()
    };
    assert!(!delete().success());
    assert_eq!(
        fs::read_to_string(experiment.join("important.txt")).unwrap(),
        "unrelated"
    );
    fs::remove_file(experiment.join("important.txt")).unwrap();
    fs::write(
        experiment.join(".ursa-voice-samples"),
        serde_json::to_vec(&fs::canonicalize(&experiment).unwrap()).unwrap(),
    )
    .unwrap();
    fs::create_dir(experiment.join("derived")).unwrap();
    fs::write(experiment.join("derived/embeddings.bin"), [1, 2, 3]).unwrap();
    fs::write(root.join("keep.txt"), "outside").unwrap();
    assert!(
        !Command::new(env!("CARGO_BIN_EXE_voice-samples"))
            .current_dir(&root)
            .arg("delete")
            .arg("experiment/../experiment")
            .status()
            .unwrap()
            .success()
    );
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root.join("keep.txt"), experiment.join("link")).unwrap();
        assert!(!delete().success());
        assert!(experiment.join("derived/embeddings.bin").exists());
        fs::remove_file(experiment.join("link")).unwrap();
    }
    assert!(delete().success());
    assert!(!experiment.exists());
    assert_eq!(
        fs::read_to_string(root.join("keep.txt")).unwrap(),
        "outside"
    );
    fs::remove_dir_all(root).unwrap();
}
