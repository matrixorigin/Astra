//! `astra config set api_url` must reject values that would break CLI startup.
use std::process::{Command, Output};

fn run(home: &std::path::Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_astra"))
        .env_clear()
        .env("HOME", home)
        .current_dir(home)
        .args(args)
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap()
}

#[test]
fn config_set_rejects_unparsable_api_url_and_keeps_cli_usable() {
    let home = tempfile::tempdir().unwrap();
    for bad in ["not a url", "http://", ""] {
        let output = run(home.path(), &["config", "set", "api_url", bad]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{bad:?} was accepted");
        assert!(stderr.contains("invalid api_url"), "{stderr}");
    }
    let list = run(home.path(), &["config", "list"]);
    assert!(
        list.status.success(),
        "{}",
        String::from_utf8_lossy(&list.stderr)
    );

    let ok = run(
        home.path(),
        &["config", "set", "api_url", "http://127.0.0.1:17001"],
    );
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let get = run(home.path(), &["config", "get", "api_url"]);
    assert_eq!(
        String::from_utf8_lossy(&get.stdout).trim(),
        "http://127.0.0.1:17001"
    );
}
