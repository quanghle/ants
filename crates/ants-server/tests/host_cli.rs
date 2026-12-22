//! Host services start independently of a human's client configuration.

#[cfg(all(unix, feature = "host"))]
mod host {
    use ants_test_support::{remove_scratch, scratch_dir};

    #[test]
    fn init_offline_needs_no_home_or_client_configuration() {
        let out = scratch_dir("host-no-home");
        let result = std::process::Command::new(env!("CARGO_BIN_EXE_ants-server"))
            .env_remove("HOME")
            .env("ANTS_COLONY", "missing")
            .env("ANTS_HUMAN", "missing")
            .args(["host", "operator", "init-offline", "--out"])
            .arg(&out)
            .output()
            .unwrap();
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
        assert!(out.join("operator.jwt").is_file());
        remove_scratch(&out);
    }
}
