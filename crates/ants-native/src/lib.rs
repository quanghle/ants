//! Native Ants file and config conventions shared by the CLI, daemon and device consumers.

pub mod completions;
pub mod creds;
pub mod profiles;

/// The OS credential store's service for Ants NKey and XKey seeds.
pub const SERVICE: &str = "ants";

/// Resolve `~` against `home` and other relative paths against `base`.
pub fn resolve(path: &std::path::Path, base: &std::path::Path, home: &std::path::Path) -> std::path::PathBuf {
    match path.strip_prefix("~") {
        Ok(rest) => home.join(rest),
        Err(_) => base.join(path),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{profiles::Profiles, resolve};

    #[test]
    fn selection_keys_are_strict_and_known_cli_settings_stay_compatible() {
        let path = Path::new("config.toml");
        let home = Path::new("home");
        let valid = "[cli]\ncreds = 'alice.creds'\nmouse = false\nnotify = 'off'\n";
        let profiles = Profiles::parse(valid, path, home).unwrap();
        assert_eq!(profiles.creds.as_deref(), Some(Path::new("alice.creds")));
        assert!(Profiles::parse(&format!("{valid}colonny = 'work'\n"), path, home).is_err());
        assert_eq!(resolve(Path::new("~/alice.creds"), Path::new("base"), home), home.join("alice.creds"));
    }
}
