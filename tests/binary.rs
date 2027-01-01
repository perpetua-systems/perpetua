use std::process::Command;

#[test]
fn prints_name_and_version() {
    let output = Command::new(env!("CARGO_BIN_EXE_perpetua"))
        .output()
        .expect("failed to run the perpetua binary");

    assert!(output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("perpetua {}\n", env!("CARGO_PKG_VERSION"))
    );
}
