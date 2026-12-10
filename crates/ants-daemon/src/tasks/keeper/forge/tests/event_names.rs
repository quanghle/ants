//! Forge events checked against their subject: the full `ACCOUNT/REPO` name and the plain `REPO` of before.

use super::*;

fn event(repo: &str, url: &str) -> Event {
    serde_json::from_value(serde_json::json!({
        "id": "01JF0000000000000000000001", "kind": "pushed", "source": "src", "sequence": 1,
        "base_url": "https://anthub.quangle.net", "repo": repo, "pull": 12, "url": url,
        "branch": "b", "author": "hudson",
    }))
    .unwrap()
}

const ID: Option<&str> = Some("01JF0000000000000000000001");

#[test]
fn full_name_is_read_with_the_plain_repo_in_the_subject() {
    let e = event("quang/ants", "https://anthub.quangle.net/quang/ants#12");
    e.check("ants.forge.ants.pull.12", ID).unwrap();
    assert!(e.check("ants.forge.quang/ants.pull.12", ID).is_err());
    assert!(e.check("ants.forge.other.pull.12", ID).is_err());
}

#[test]
fn plain_repo_is_still_read() {
    event("ants", "https://anthub.quangle.net/ants#12").check("ants.forge.ants.pull.12", ID).unwrap();
}

#[test]
fn url_must_carry_the_name_the_event_gives() {
    let e = event("quang/ants", "https://anthub.quangle.net/ants#12");
    assert!(e.check("ants.forge.ants.pull.12", ID).is_err());
}

#[test]
fn invalid_names_are_refused() {
    for repo in ["quang/", "/ants", "a/b/c", "Quang/ants", "quang/an ts", ""] {
        let e = event(repo, &format!("https://anthub.quangle.net/{repo}#12"));
        let last = repo.rsplit('/').next().unwrap();
        assert!(e.check(&format!("ants.forge.{last}.pull.12"), ID).is_err(), "{repo:?}");
    }
}
