//! Shell registration for the independent `ants` CLI; both it and the legacy operator can use the same shell paths.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow, bail};
use clap_complete::env::Shells;

/// The variable shell scripts set when asking `ants` for candidates.
pub const VAR: &str = "ANTS_COMPLETE";

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Shell {
    Bash,
    Zsh,
    Fish,
}

impl Shell {
    pub fn name(self) -> &'static str {
        match self {
            Self::Bash => "bash",
            Self::Zsh => "zsh",
            Self::Fish => "fish",
        }
    }

    /// The shell `$SHELL` names, if it is supported.
    pub fn login() -> Option<Self> {
        let shell = PathBuf::from(std::env::var_os("SHELL")?);
        match shell.file_name()?.to_str()? {
            "bash" => Some(Self::Bash),
            "zsh" => Some(Self::Zsh),
            "fish" => Some(Self::Fish),
            _ => None,
        }
    }

    /// A script registering `ants` that runs `bin` for its candidates.
    pub fn script(self, bin: &str) -> Result<String> {
        let mut out = Vec::new();
        let shells = Shells::builtins();
        let completer = shells.completer(self.name()).ok_or_else(|| anyhow!("no completer for {}", self.name()))?;
        completer.write_registration(VAR, "ants", "ants", bin, &mut out)?;
        let mut script = String::from_utf8(out)?;
        if self == Self::Zsh {
            // A file loaded from fpath is run as _ants on the first completion; register and then complete.
            script.push_str("[[ $funcstack[1] == _ants ]] && _clap_dynamic_completer_ants \"$@\"\n");
        }
        Ok(script)
    }

    /// The shell's per-user target; only absolute XDG overrides are honored.
    pub fn target(self, home: &Path, env: &dyn Fn(&str) -> Option<OsString>) -> PathBuf {
        let xdg = |var: &str, default: &str| match env(var).map(PathBuf::from) {
            Some(dir) if dir.is_absolute() => dir,
            _ => home.join(default),
        };
        match self {
            Self::Bash => xdg("XDG_DATA_HOME", ".local/share").join("bash-completion/completions/ants"),
            Self::Zsh => xdg("XDG_DATA_HOME", ".local/share").join("zsh/site-functions/_ants"),
            Self::Fish => xdg("XDG_CONFIG_HOME", ".config").join("fish/completions/ants.fish"),
        }
    }

    /// What the shell may still need to load the target.
    pub fn hint(self, home: &Path, target: &Path) -> Option<String> {
        match self {
            Self::Bash => Some(format!(
                "bash-completion 2 loads it; without bash-completion, add `source {}` to ~/.bashrc",
                target.display()
            )),
            Self::Zsh => {
                let dir = target.parent()?;
                let zshrc = match std::fs::read_to_string(home.join(".zshrc")) {
                    Ok(text) => text,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
                    Err(_) => {
                        return Some(format!(
                            "could not read ~/.zshrc; add `fpath=({} $fpath)` to it before compinit",
                            dir.display()
                        ));
                    }
                };
                let named = |d: &Path| d.to_str().is_some_and(|d| zshrc.contains(d));
                let tilde = dir.strip_prefix(home).ok().map(|rest| Path::new("~").join(rest));
                if named(dir) || tilde.as_deref().is_some_and(named) {
                    return None;
                }
                Some(format!("add `fpath=({} $fpath)` to ~/.zshrc, before compinit", dir.display()))
            }
            Self::Fish => None,
        }
    }
}

impl std::fmt::Display for Shell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Installed {
    New,
    Updated,
    Unchanged,
}

pub struct Install {
    pub shell: Shell,
    pub path: PathBuf,
    pub installed: Installed,
    pub hint: Option<String>,
}

impl std::fmt::Display for Install {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let done = match self.installed {
            Installed::New => "installed",
            Installed::Updated => "updated",
            Installed::Unchanged => "up to date",
        };
        write!(f, "{} completions {done}: {}", self.shell, self.path.display())?;
        if let Some(hint) = &self.hint {
            write!(f, "\n  {hint}")?;
        }
        Ok(())
    }
}

/// Print a shell script or install it in the invoking user's home.
pub fn run(shell: Option<Shell>, install: bool) -> Result<()> {
    let shell = match shell.or_else(Shell::login) {
        Some(shell) => shell,
        None => bail!("$SHELL is not bash, zsh or fish: name the shell"),
    };
    if install {
        let home = std::env::home_dir().context("no home directory")?;
        println!("{}", install_in(shell, &home, &|var| std::env::var_os(var), &bin(), false)?);
    } else {
        print!("{}", shell.script(&bin())?);
    }
    Ok(())
}

/// Write the shell script unless it already matches; a dry run never writes.
pub fn install_in(
    shell: Shell,
    home: &Path,
    env: &dyn Fn(&str) -> Option<OsString>,
    bin: &str,
    dry_run: bool,
) -> Result<Install> {
    let path = shell.target(home, env);
    let script = shell.script(bin)?;
    let installed = match std::fs::read_to_string(&path) {
        Ok(text) if text == script => Installed::Unchanged,
        Ok(_) => Installed::Updated,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Installed::New,
        Err(error) if error.kind() == std::io::ErrorKind::InvalidData => Installed::Updated,
        Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
    };
    if installed != Installed::Unchanged && !dry_run {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        }
        std::fs::write(&path, &script).with_context(|| format!("writing {}", path.display()))?;
    }
    let hint = shell.hint(home, &path);
    Ok(Install { shell, path, installed, hint })
}

/// The invoked binary name when it is on PATH, otherwise its absolute path.
pub fn bin() -> String {
    let arg0 = std::env::args_os().next().map_or_else(|| "ants".into(), PathBuf::from);
    let path = match arg0.components().count() {
        1 => arg0,
        _ => std::path::absolute(&arg0).unwrap_or(arg0),
    };
    path.to_string_lossy().into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scripts_use_ants_and_install_once_in_the_shells_user_paths() {
        let home = std::env::temp_dir().join(format!("ants-completions-{}", std::process::id()));
        std::fs::create_dir_all(&home).unwrap();
        for shell in [Shell::Bash, Shell::Zsh, Shell::Fish] {
            let script = shell.script("/opt/ants dir/ants").unwrap();
            assert!(script.contains(VAR) && script.contains("'/opt/ants dir/ants'"), "{shell}: {script}");
        }
        assert!(Shell::Zsh.script("ants").unwrap().starts_with("#compdef ants"));
        let install =
            |shell, env: &dyn Fn(&str) -> Option<OsString>, dry| install_in(shell, &home, env, "ants", dry).unwrap();
        let env = |_: &str| None;
        assert_eq!(install(Shell::Fish, &env, true).installed, Installed::New);
        assert!(!install(Shell::Fish, &env, true).path.exists());
        assert_eq!(install(Shell::Fish, &env, false).installed, Installed::New);
        assert_eq!(install(Shell::Fish, &env, false).installed, Installed::Unchanged);
        assert_eq!(install(Shell::Zsh, &env, false).installed, Installed::New);
        assert!(install(Shell::Zsh, &env, false).hint.unwrap().contains("fpath=("));
        std::fs::write(home.join(".zshrc"), "fpath=(~/.local/share/zsh/site-functions $fpath)\n").unwrap();
        assert!(install(Shell::Zsh, &env, false).hint.is_none());
        let xdg = home.join("xdg");
        let env = |key: &str| (key == "XDG_DATA_HOME").then(|| xdg.clone().into_os_string());
        assert_eq!(install(Shell::Bash, &env, true).path, xdg.join("bash-completion/completions/ants"));
        let relative = |_: &str| Some("relative".into());
        assert_eq!(install(Shell::Fish, &relative, true).path, home.join(".config/fish/completions/ants.fish"));
        std::fs::remove_dir_all(home).unwrap();
    }
}
