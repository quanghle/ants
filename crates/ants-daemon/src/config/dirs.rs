//! The directories a daemon keeps one colony's files in on its machine ([`Dirs`]): the auth directory its credentials
//! are looked for in, the base of its ants' homes, and the leaf node it inspects. The defaults serve a machine of one
//! colony; the top-level `auth_dir`, `homes` and `leaf_config` keep a second colony's daemon off the first one's files.

use std::path::{Path, PathBuf};

use super::resolve;

/// The default auth directory under the home directory `~` stands for.
const AUTH: &str = ".config/ants/auth";
/// The default leaf node configuration under it.
const LEAF: &str = ".config/ants/leaf.conf";

/// Where a daemon looks for the credentials of its colony and keeps its ants' homes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dirs {
    /// The top-level `auth_dir`, else `~/.config/ants/auth`: where the host credentials (`host.creds`,
    /// `host-<machine>.creds`) and those of the built-in ants (`system-messenger.creds`, `system-sage.creds`) are
    /// looked for, and watched for coming, going or changing.
    pub auth: PathBuf,
    /// The top-level `homes`, else `~/.ants/agents`: the directory holding the home of every ant naming none,
    /// the built-in ants' included.
    pub homes: PathBuf,
    /// Whether `auth` is the default one, which is the only one the machine's default leaf node serves.
    default_auth: bool,
    /// The top-level `leaf_config`, resolved, as written.
    leaf_config: Option<PathBuf>,
    /// The machine's default leaf node configuration, `~/.config/ants/leaf.conf`.
    default_leaf: PathBuf,
}

impl Dirs {
    /// The directories of a daemon whose file sets none of them, `home` standing for `~`.
    pub fn default_in(home: &Path) -> Self {
        Self::resolve((None, None, None), Path::new("."), home)
    }

    /// The directories the top-level `auth_dir`, `homes` and `leaf_config` name, relative ones being relative to
    /// `base`, the config file's directory.
    pub(super) fn resolve(
        (auth, homes, leaf): (Option<&Path>, Option<&Path>, Option<&Path>),
        base: &Path,
        home: &Path,
    ) -> Self {
        let default_auth = home.join(AUTH);
        Self {
            default_auth: auth.is_none_or(|auth| resolve(auth, base, home) == default_auth),
            auth: auth.map_or(default_auth, |auth| resolve(auth, base, home)),
            homes: homes.map_or_else(|| home.join(".ants").join("agents"), |homes| resolve(homes, base, home)),
            leaf_config: leaf.map(|leaf| resolve(leaf, base, home)),
            default_leaf: home.join(LEAF),
        }
    }

    /// The home of `ant` unless its entry names another: `homes/<ant>`.
    pub fn home_of(&self, ant: &str) -> PathBuf {
        self.homes.join(ant)
    }

    /// The credentials of the ant `name` the auth directory holds: `<auth>/<name>.creds`.
    pub fn creds_of(&self, name: &str) -> PathBuf {
        self.auth.join(format!("{name}.creds"))
    }

    /// The configuration of the leaf node the daemon inspects, and renews the uplink of when it adds an ant: the
    /// top-level `leaf_config`, else the configuration the `[nats_server]` table runs (`managed`), else the machine's
    /// `~/.config/ants/leaf.conf` where the auth directory is the default one, else `leaf.conf` in the auth directory,
    /// so that another colony's daemon never touches the machine's leaf node. The file need not exist: a colony
    /// without a leaf node has none there.
    pub fn leaf_config(&self, managed: Option<&Path>) -> PathBuf {
        self.leaf_config
            .clone()
            .or_else(|| managed.map(Path::to_path_buf))
            .unwrap_or_else(|| if self.default_auth { self.default_leaf.clone() } else { self.auth.join("leaf.conf") })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_are_the_machines_one_colony_files() {
        let dirs = Dirs::default_in(Path::new("/home/a"));
        assert_eq!(dirs.auth, Path::new("/home/a/.config/ants/auth"));
        assert_eq!(dirs.home_of("dev-a"), Path::new("/home/a/.ants/agents/dev-a"));
        assert_eq!(dirs.creds_of("system-sage"), Path::new("/home/a/.config/ants/auth/system-sage.creds"));
        assert_eq!(dirs.leaf_config(None), Path::new("/home/a/.config/ants/leaf.conf"));
    }

    #[test]
    fn a_colonys_own_directories_leave_the_default_leaf_node_alone() {
        let home = Path::new("/home/a");
        let base = Path::new("/home/a/.ants/colonies/work");
        let named = |auth: Option<&str>, leaf: Option<&str>| {
            Dirs::resolve((auth.map(Path::new), Some(Path::new("agents")), leaf.map(Path::new)), base, home)
        };
        let work = named(Some("~/.config/ants/colonies/work"), None);
        assert_eq!(work.auth, Path::new("/home/a/.config/ants/colonies/work"));
        assert_eq!(work.homes, Path::new("/home/a/.ants/colonies/work/agents"), "relative to the file");
        assert_eq!(
            work.leaf_config(None),
            work.auth.join("leaf.conf"),
            "not the default leaf node of the other colony"
        );
        let managed = Path::new("/srv/work-leaf.conf");
        assert_eq!(work.leaf_config(Some(managed)), managed, "the managed nats-server's");
        let own = named(Some("~/.config/ants/colonies/work"), Some("~/.config/ants/colonies/work/leaf.conf"));
        assert_eq!(own.leaf_config(Some(managed)), Path::new("/home/a/.config/ants/colonies/work/leaf.conf"));
        let spelled = named(Some("~/.config/ants/auth"), None);
        assert_eq!(spelled.leaf_config(None), Path::new("/home/a/.config/ants/leaf.conf"), "the default dir");
    }
}
