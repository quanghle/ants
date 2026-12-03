//! The colony's settings: every ant, assistant and human reads them by direct gets naming no subject; only a human
//! creates their bucket and puts them, on their one key.

use super::*;

#[test]
fn every_user_reads_the_colony_settings_and_only_humans_write_them() {
    let human = Permissions::for_user(&p("alice"), Role::Human);
    let ant = Permissions::for_user(&p("dev-a"), Role::Ant);
    let assistant = Permissions::for_assistant(&p("pa"), &p("alice"));
    for perms in [&human, &ant, &assistant] {
        assert!(perms.publishes("$JS.API.DIRECT.GET.KV_ants_colony_settings"), "the settings are read");
    }
    for s in ["$KV.ants_colony_settings.colony", "$JS.API.STREAM.CREATE.KV_ants_colony_settings"] {
        assert!(human.publishes(s), "{s} is a human's");
        assert!(!ant.publishes(s) && !assistant.publishes(s), "{s} is no ant's, an assistant's neither");
    }
    assert!(!human.publishes("$KV.ants_colony_settings.other"), "the settings are one key");
    assert!(!ant.publishes("$JS.API.STREAM.INFO.KV_ants_colony_settings"), "an ant reads the key alone");
    let host = Permissions::for_host(&Machine::from_hostname("box"));
    assert!(!host.publishes("$KV.ants_colony_settings.colony"), "no machine writes them");
}
