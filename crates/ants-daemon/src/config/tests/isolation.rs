//! A second colony's daemon on one machine: `auth_dir`, `homes` and `leaf_config` keep its credentials, ant homes and
//! leaf node apart from the first colony's.

use super::*;

/// Two config files of one machine, the second naming its own directories, and their loads.
struct Machine2 {
    home: PathBuf,
}

impl Machine2 {
    fn new(name: &str) -> Self {
        let home = ants_test_support::scratch_dir(name).canonicalize().unwrap();
        Self { home }
    }

    fn load(&self, dir: &str, text: &str) -> Loaded {
        let path = self.home.join(dir).join("config.toml");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        parse(&format!("harness = \"copilot\"\nhuman = \"human\"\n{text}"), &path, &self.home).unwrap()
    }

    fn issue(&self, auth: &str, name: &str) -> PathBuf {
        let path = self.home.join(auth).join(format!("{name}.creds"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "").unwrap();
        path
    }
}

impl Drop for Machine2 {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

fn ant(name: &str, more: &str) -> String {
    format!("[[ant]]\nname = \"{name}\"\nworkdir = \".\"\n{more}\n")
}

#[test]
fn a_colonys_directories_hold_its_ants_homes_builtin_ants_and_credentials_apart_from_the_default_ones() {
    let machine = Machine2::new("config-colonies");
    let default_sage = machine.issue(".config/ants/auth", "system-sage");
    let work_sage = machine.issue(".config/ants/colonies/work", "system-sage");
    let work_messenger = machine.issue(".config/ants/colonies/work", "system-messenger");
    let work_host = machine.issue(".config/ants/colonies/work", "host");

    let first = machine.load("first", &ant("dev-a", ""));
    assert_eq!(first.dirs, Dirs::default_in(&machine.home));
    assert_eq!(first.ants[0].home, None, "the default needs no home written");
    let sage = first.ants.iter().find(|a| a.is_sage).unwrap();
    assert_eq!(
        (sage.creds.as_ref(), sage.home.as_ref()),
        (Some(&default_sage), Some(&machine.home.join(".ants/agents/system-sage")))
    );
    assert_eq!(first.leaf_config, machine.home.join(".config/ants/leaf.conf"));

    let work = machine.load(
        "work",
        &format!(
            "auth_dir = \"~/.config/ants/colonies/work\"\nhomes = \"~/.ants/colonies/work/agents\"\n{}",
            ant("dev-a", "")
        ),
    );
    let agents = machine.home.join(".ants/colonies/work/agents");
    let by_name = |name: &str| work.ants.iter().find(|a| a.name.as_str() == name).unwrap();
    assert_eq!(by_name("dev-a").home, Some(agents.join("dev-a")), "the same name, another home");
    let sage = by_name("system-sage");
    assert_eq!((sage.creds.as_ref(), sage.home.as_ref()), (Some(&work_sage), Some(&agents.join("system-sage"))));
    let messenger = by_name("system-messenger");
    assert_eq!(
        (messenger.creds.as_ref(), messenger.home.as_ref()),
        (Some(&work_messenger), Some(&agents.join("system-messenger")))
    );
    assert_eq!(work.host.creds, Some(work_host), "the host credentials come from the colony's directory");
    assert_eq!(work.leaf_config, work.dirs.auth.join("leaf.conf"), "the machine's leaf node is another colony's");
    let configured = by_name("dev-a").clone().into_config("nats://unused", &work.harnesses).unwrap();
    assert_eq!(configured.storage.home, agents.join("dev-a"));

    let explicit = machine.load("work", &format!("homes = \"agents\"\n{}", ant("dev-b", "home = \"~/elsewhere\"")));
    let by_name = |name: &str| explicit.ants.iter().find(|a| a.name.as_str() == name).unwrap();
    assert_eq!(by_name("dev-b").home, Some(machine.home.join("elsewhere")), "an ant's own home comes first");
    assert_eq!(by_name("system-sage").home, Some(machine.home.join("work/agents/system-sage")), "relative to the file");
}

#[test]
fn the_leaf_node_is_the_files_else_the_managed_servers_else_the_default_auth_directorys() {
    let machine = Machine2::new("config-leaf");
    let load = |text: &str| machine.load("work", &format!("{text}{}", ant("dev-a", ""))).leaf_config;
    let default = machine.home.join(".config/ants/leaf.conf");
    assert_eq!(load(""), default);
    assert_eq!(
        load("auth_dir = \"~/.config/ants/colonies/work\"\n"),
        machine.home.join(".config/ants/colonies/work/leaf.conf")
    );
    let nats_server = "[nats_server]\nconfig = \"leaf.conf\"\n";
    let beside = machine.home.join("work/leaf.conf");
    assert_eq!(load(&format!("auth_dir = \"~/c\"\n{nats_server}")), beside, "the [nats_server] one");
    assert_eq!(load(&format!("leaf_config = \"~/mine.conf\"\n{nats_server}")), machine.home.join("mine.conf"));
    assert_eq!(load("leaf_config = \"mine.conf\"\n"), machine.home.join("work/mine.conf"));
}
