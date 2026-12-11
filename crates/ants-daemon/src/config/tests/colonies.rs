//! The CLI's colonies: which `[colonies.<name>]` profile gives the connection (`--colony`, then `[cli]` `colony`, then
//! the legacy `[cli]` and top level), the colonies a file defines, and adding, defaulting and removing one in place.

use super::*;
use crate::config::colonies::{self as files, Activate, New, Profiles};

const FILE: &str = "# my colonies\nnats = \"nats://leaf:4222\"\njs_domain = \"leafd\"\n\n[cli]\n# the default\ncolony = \"work\"\n\
                    nats = \"nats://legacy:4222\"\ncreds = \"legacy.creds\"\nhuman = \"legacy\"\n\n\
                    [colonies.work]\nnats = \"wss://hub.work.example/nats\" # the hub\n\
                    creds = \"~/.config/ants/colonies/work/alice.creds\"\njs_domain = \"hub\"\n\
                    auth_dir = \"auth/work\"\nconfig = \"~/.ants/colonies/work/config.toml\"\n\n\
                    [colonies.personal]\nnats = \"wss://shared.example/nats\"\ncreds = \"personal.creds\"\n";

fn cli(text: &str, explicit: Option<&str>) -> Result<CliDefaults> {
    CliDefaults::parse_in(text, Path::new("/team/config.toml"), Path::new("/home/alice"), explicit)
}

#[test]
fn a_selected_colony_gives_the_connection_in_place_of_cli_and_the_top_level() {
    let by_default = cli(FILE, None).unwrap();
    assert_eq!(by_default.nats.as_deref(), Some("wss://hub.work.example/nats"));
    assert_eq!(by_default.creds.as_deref(), Some(Path::new("/home/alice/.config/ants/colonies/work/alice.creds")));
    assert_eq!(by_default.js_domain.as_ref().map(JsDomain::as_str), Some("hub"));
    assert_eq!(by_default.human, None, "the credentials name the human, not a legacy human");
    let colony = by_default.colony.as_ref().unwrap();
    assert_eq!(colony.name, "work");
    assert_eq!(colony.auth_dir.as_deref(), Some(Path::new("/team/auth/work")), "relative to the file");
    assert_eq!(colony.config.as_deref(), Some(Path::new("/home/alice/.ants/colonies/work/config.toml")));

    let named = cli(FILE, Some("personal")).unwrap();
    assert_eq!(named.nats.as_deref(), Some("wss://shared.example/nats"));
    assert_eq!(named.creds.as_deref(), Some(Path::new("/team/personal.creds")));
    assert_eq!(named.js_domain, None, "no colony takes another's JetStream domain, nor the top level's");
    assert_eq!(named.colony.as_ref().unwrap().name, "personal");

    let without = FILE.replace("colony = \"work\"\n", "");
    let legacy = cli(&without, None).unwrap();
    assert_eq!(legacy.nats.as_deref(), Some("nats://legacy:4222"));
    assert_eq!(legacy.creds.as_deref(), Some(Path::new("/team/legacy.creds")));
    assert_eq!(legacy.js_domain.as_ref().map(JsDomain::as_str), Some("leafd"));
    assert_eq!(legacy.human.as_ref().map(UserId::as_str), Some("legacy"));
    assert_eq!(legacy.colony, None);
    assert_eq!(cli(&without, Some("work")).unwrap().colony.unwrap().name, "work", "--colony alone selects");
}

#[test]
fn a_colony_the_file_does_not_define_is_refused_naming_those_it_does() {
    let flag = format!("{:#}", cli(FILE, Some("play")).unwrap_err());
    assert!(flag.contains("--colony names the colony \"play\"") && flag.contains("personal, work"), "{flag}");
    let default = format!("{:#}", cli(&FILE.replace("\"work\"\n", "\"gone\"\n"), None).unwrap_err());
    assert!(default.contains("[cli] colony names the colony \"gone\""), "{default}");
    let none = format!("{:#}", cli("", Some("work")).unwrap_err());
    assert!(none.contains("defines none"), "{none}");
    for bad in [
        "[colonies.Work]\nnats = \"nats://h\"\ncreds = \"c\"",
        "[colonies.\"a b\"]\nnats = \"nats://h\"\ncreds = \"c\"",
    ] {
        assert!(format!("{:#}", cli(bad, None).unwrap_err()).contains("is not a colony name"), "{bad}");
    }
    assert!(cli("[colonies.work]\nnats = \"nats://h\"\n", None).is_err(), "credentials are needed");
    assert!(cli("[colonies.work]\nnats = \"nats://h\"\ncreds = \"c\"\nhuman = \"x\"\n", None).is_err());
    assert!(cli("[cli]\ncolony = \"work\"\n[colonies.work]\nnats = \"nats://u:p@h\"\ncreds = \"c\"\n", None).is_err());
    assert!(parse_all(FILE).is_ok(), "the daemon accepts the tables, and ignores them");
}

#[test]
fn colonies_are_added_defaulted_and_removed_with_the_comments_kept() {
    let dir = ants_test_support::scratch_dir("colonies-edit");
    let path = dir.join("config.toml");
    let new = |name| New {
        name,
        nats: "wss://hub.example/nats",
        creds: Path::new("/creds/alice.creds"),
        js_domain: None,
        auth_dir: None,
        config: None,
    };
    let top = "# mine\nnats = \"nats://leaf:4222\" # the leaf\n\n[cli] # the CLI\ncreds = \"me.creds\"\n";
    std::fs::write(&path, top).unwrap();

    let added = files::add(&path, &new("work"), false, Activate::IfUnset).unwrap();
    assert_eq!((added.updated, added.active), (false, false), "[cli] names credentials already");
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(text.starts_with(top), "{text}");
    assert!(
        text.ends_with("\n[colonies.work]\nnats = \"wss://hub.example/nats\"\ncreds = \"/creds/alice.creds\"\n"),
        "{text}"
    );
    let err = files::add(&path, &new("work"), false, Activate::No).unwrap_err().to_string();
    assert!(err.contains("defined already"), "{err}");
    assert!(files::add(&path, &new("Work"), false, Activate::No).is_err());

    let extra = New { js_domain: Some(&"hub".parse().unwrap()), ..new("home") };
    assert!(files::add(&path, &extra, false, Activate::Yes).unwrap().active);
    files::use_colony(&path, "work").unwrap();
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(text.contains("[cli] # the CLI\ncreds = \"me.creds\"\ncolony = \"work\"\n"), "{text}");
    let profiles = Profiles::load(&path).unwrap();
    assert_eq!(profiles.default.as_deref(), Some("work"));
    assert_eq!(profiles.colonies["home"].js_domain.as_ref().map(JsDomain::as_str), Some("hub"));
    let err = files::use_colony(&path, "play").unwrap_err().to_string();
    assert!(err.contains("does not define the colony \"play\"") && err.contains("home, work"), "{err}");

    let updated =
        files::add(&path, &New { nats: "wss://moved.example/nats", ..new("home") }, true, Activate::No).unwrap();
    assert!(updated.updated);
    let moved = Profiles::load(&path).unwrap();
    assert_eq!(moved.colonies["home"].nats, "wss://moved.example/nats");
    assert_eq!(moved.colonies["home"].js_domain.as_ref().map(JsDomain::as_str), Some("hub"), "a key not given stays");

    assert!(!files::remove(&path, "home").unwrap());
    assert!(files::remove(&path, "work").unwrap(), "it was the default");
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(!text.contains("colonies") && !text.contains("colony"), "{text}");
    assert!(text.starts_with(top), "{text}");
    assert!(files::remove(&path, "work").is_err());

    let fresh = dir.join("fresh/config.toml");
    let first = files::add(&fresh, &new("work"), false, Activate::IfUnset).unwrap();
    assert!(first.active, "nothing else is the default");
    assert_eq!(
        std::fs::read_to_string(&fresh).unwrap(),
        "[colonies.work]\nnats = \"wss://hub.example/nats\"\ncreds = \"/creds/alice.creds\"\n\n[cli]\ncolony = \"work\"\n"
    );
    assert!(files::remove(&fresh, "work").unwrap());
    assert_eq!(std::fs::read_to_string(&fresh).unwrap().trim(), "", "no empty [cli] stays");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_forge_is_the_selected_colonys_else_cli_and_is_the_origin_of_one() {
    let file = FILE
        .replace("[cli]\n", "[cli]\nforge = \"https://anthub.cli.example\"\n")
        .replace("[colonies.work]\n", "[colonies.work]\nforge = \"https://anthub.work.example:8443\"\n");
    assert_eq!(cli(&file, None).unwrap().forge.as_deref(), Some("https://anthub.work.example:8443"));
    let other = cli(&file, Some("personal")).unwrap();
    assert_eq!(
        other.forge, None,
        "a colony without a forge does not take [cli]'s, which another colony's credentials may not meet"
    );
    assert_eq!(other.colony.unwrap().forge, None);
    let legacy = cli(&file.replace("colony = \"work\"\n", ""), None).unwrap();
    assert_eq!(legacy.forge.as_deref(), Some("https://anthub.cli.example"), "[cli]'s without a colony");
    assert_eq!(cli(FILE, None).unwrap().forge, None, "none leaves the views off");
    assert!(parse_all(&file).is_ok(), "the daemon accepts the key");
    for bad in [
        "https://anthub.example/",
        "https://anthub.example/path",
        "ftp://anthub.example",
        "anthub.example",
        "https://github.com",
    ] {
        let in_cli = format!("[cli]\nforge = {bad:?}\n");
        let in_colony = format!("[colonies.work]\nnats = \"nats://h\"\ncreds = \"c\"\nforge = {bad:?}\n");
        for text in [in_cli, in_colony] {
            assert!(format!("{:#}", cli(&text, None).unwrap_err()).contains("is no origin of a forge"), "{text}");
        }
    }
}
