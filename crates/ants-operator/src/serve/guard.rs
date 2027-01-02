//! The single-colony guard of `ants daemon`: one daemon serves one colony, so every credentials file it is configured
//! with must be signed by one bus account, and the ants it serves either all hold credentials or none does. Checked at
//! start and at every reload, where a failure keeps the ants running as they are.

use std::collections::BTreeMap;
use std::path::Path;

use ants_daemon::config::{Ant, HostSettings};
use ants_daemon::schedule::Schedule;
use ants_daemon::secrets::creds::Seed;
use anyhow::{Context as _, Result, anyhow, bail};

/// Check that the credentials of `ants`, of the `schedules` and the host's (`host`) name one bus account, and that no
/// ant or schedule is served without credentials beside others served with them.
///
/// Fails closed: a credentials file that cannot be read or parsed, such as one half written while an edit or a renewal
/// is under way, fails the check rather than being skipped, so a reload keeps the previous configuration.
pub(super) fn one_colony(ants: &[Ant], schedules: &[Schedule], host: Option<&HostSettings>) -> Result<()> {
    let served: Vec<(String, Option<&Path>)> = ants
        .iter()
        .map(|ant| (format!("ant {}", ant.name), ant.creds.as_deref()))
        .chain(schedules.iter().map(|schedule| (format!("schedule {}", schedule.name), schedule.creds.as_deref())))
        .collect();
    let mut accounts: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut read = |what: &str, path: &Path| -> Result<()> {
        let account = account_of(path).with_context(|| format!("{what}: credentials {}", path.display()))?;
        accounts.entry(account).or_default().push(what.to_owned());
        Ok(())
    };
    for (what, creds) in &served {
        if let Some(creds) = creds {
            read(what, creds)?;
        }
    }
    if let Some(creds) = host.and_then(|host| host.creds.as_ref()) {
        read("the host connection ([host] creds)", creds)?;
    }
    if accounts.len() > 1 {
        let named: Vec<String> = accounts
            .iter()
            .map(|(account, holders)| format!("account {account} signed the credentials of {}", holders.join(", ")))
            .collect();
        bail!(
            "the credentials belong to {} bus accounts, so to several colonies: {}; one daemon serves one colony, so \
             run a separate `ants-node daemon --config FILE` for each",
            accounts.len(),
            named.join("; ")
        );
    }
    let (with, without): (Vec<&str>, Vec<&str>) = {
        let (with, without): (Vec<_>, Vec<_>) = served.iter().partition(|(_, creds)| creds.is_some());
        (with.iter().map(|(what, _)| what.as_str()).collect(), without.iter().map(|(what, _)| what.as_str()).collect())
    };
    if !with.is_empty() && !without.is_empty() {
        bail!(
            "{} {} credentials and {} {} none: one daemon serves a colony whose server takes credentials or one whose \
             server takes none, not both; give every ant and schedule its creds, or run a separate `ants-node daemon \
             --config FILE` for those without",
            with.join(", "),
            if with.len() == 1 { "has" } else { "have" },
            without.join(", "),
            if without.len() == 1 { "has" } else { "have" },
        );
    }
    Ok(())
}

/// The public key of the bus account that signed the credentials file at `path`, whose seed, or the public key it is
/// stored under, is whole and the user JWT's: a file the ant could not connect with fails here, not at its restart.
fn account_of(path: &Path) -> Result<String> {
    let text = std::fs::read_to_string(path).context("cannot be read")?;
    let jwt = crate::auth::creds_jwt(&text).context("no user JWT (a half-written file?)")?;
    let (claims, body) =
        crate::auth::verified_body(jwt).context("the user JWT does not verify (a half-written file?)")?;
    let key = match ants_daemon::secrets::creds::seed_of(&text).context("no seed (a half-written file?)")? {
        Seed::File(seed) => nkeys::KeyPair::from_seed(seed)
            .map_err(|e| anyhow!("the seed does not parse (a half-written file?): {e}"))?
            .public_key(),
        Seed::Stored(key) => key.to_owned(),
    };
    if key != claims.sub {
        bail!("the seed is not of the user JWT's key {} (a half-written file?)", claims.sub);
    }
    Ok(account_in(&claims.iss, &body))
}

/// The account a user JWT of issuer `iss` and claims `body` belongs to: its `nats.issuer_account` where an account
/// signing key signed it, else `iss`, the account itself.
fn account_in(iss: &str, body: &serde_json::Value) -> String {
    body["nats"]["issuer_account"].as_str().unwrap_or(iss).to_owned()
}

#[cfg(test)]
mod tests {
    //! Tests of the single-colony guard: the accounts of the credentials, ants with and without them, and files
    //! unreadable or half written.

    use std::path::PathBuf;

    use super::*;

    fn issued(dir: &Path, account: &str, user: &str) -> PathBuf {
        let keys = dir.join(account);
        if !keys.exists() {
            crate::auth::init(&keys).unwrap();
        }
        let out = dir.join(format!("{account}-{user}.creds"));
        crate::auth::issue_host(&keys, &user.parse().unwrap(), None, &out).unwrap();
        out
    }

    fn ant(name: &str, creds: Option<&Path>) -> Ant {
        Ant { creds: creds.map(Path::to_owned), ..Ant::new(name.parse().unwrap(), PathBuf::from(".")) }
    }

    #[test]
    fn credentials_of_one_account_pass_and_of_two_are_refused_naming_both_holders() {
        let dir = ants_test_support::scratch_dir("guard-accounts").canonicalize().unwrap();
        let (a1, a2, b) = (issued(&dir, "a", "m1"), issued(&dir, "a", "m2"), issued(&dir, "b", "m3"));
        let host = |creds: &Path| HostSettings { creds: Some(creds.to_owned()), ..HostSettings::default() };
        one_colony(&[ant("dev-a", Some(&a1)), ant("dev-b", Some(&a2))], &[], Some(&host(&a1))).unwrap();
        one_colony(&[ant("dev-a", None), ant("dev-b", None)], &[], None).unwrap();
        one_colony(&[ant("dev-a", None)], &[], Some(&host(&a1))).unwrap();

        let err =
            format!("{:#}", one_colony(&[ant("dev-a", Some(&a1)), ant("dev-b", Some(&b))], &[], None).unwrap_err());
        assert!(err.contains("2 bus accounts") && err.contains("ant dev-a") && err.contains("ant dev-b"), "{err}");
        assert!(err.contains("ants-node daemon --config"), "{err}");
        let err = format!("{:#}", one_colony(&[ant("dev-a", Some(&a1))], &[], Some(&host(&b))).unwrap_err());
        assert!(err.contains("the host connection") && err.contains("ant dev-a"), "{err}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn schedule(name: &str, creds: Option<&Path>) -> Schedule {
        let creds = creds.map_or_default(|path| format!("creds = {:?}\n", path.display().to_string()));
        let text = format!("name = \"{name}\"\n{creds}cron = \"0 3 * * *\"\nant = \"dev-a\"\ntext = \"go\"\n");
        Schedule::from_entry(toml::from_str(&text).unwrap(), None, Path::to_path_buf).unwrap()
    }

    #[test]
    fn the_credentials_of_a_schedule_belong_to_the_same_colony_as_the_ants() {
        let dir = ants_test_support::scratch_dir("guard-schedule").canonicalize().unwrap();
        let (a1, a2, b) = (issued(&dir, "a", "m1"), issued(&dir, "a", "m2"), issued(&dir, "b", "m3"));
        let ants = [ant("dev-a", Some(&a1))];
        one_colony(&ants, &[schedule("nightly", Some(&a2))], None).unwrap();

        let err = format!("{:#}", one_colony(&ants, &[schedule("nightly", Some(&b))], None).unwrap_err());
        assert!(
            err.contains("2 bus accounts") && err.contains("ant dev-a") && err.contains("schedule nightly"),
            "{err}"
        );
        let err = format!("{:#}", one_colony(&ants, &[schedule("nightly", None)], None).unwrap_err());
        assert!(err.contains("ant dev-a has credentials and schedule nightly has none"), "{err}");
        let err =
            format!("{:#}", one_colony(&[ant("dev-a", None)], &[schedule("nightly", Some(&a1))], None).unwrap_err());
        assert!(err.contains("schedule nightly has credentials and ant dev-a has none"), "{err}");

        let torn = dir.join("torn.creds");
        std::fs::write(&torn, "").unwrap();
        let err = format!("{:#}", one_colony(&ants, &[schedule("nightly", Some(&torn))], None).unwrap_err());
        assert!(err.contains("schedule nightly") && err.contains("no user JWT"), "{err}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn credentials_signed_by_an_account_signing_key_belong_to_the_account_it_names() {
        let named = serde_json::json!({ "nats": { "issuer_account": "ACCOUNT" } });
        assert_eq!(account_in("SIGNING-KEY", &named), "ACCOUNT");
        assert_eq!(account_in("ACCOUNT", &serde_json::json!({ "nats": {} })), "ACCOUNT");
    }

    #[test]
    fn ants_with_and_without_credentials_are_not_served_together() {
        let dir = ants_test_support::scratch_dir("guard-mixed").canonicalize().unwrap();
        let creds = issued(&dir, "a", "m1");
        let err =
            format!("{:#}", one_colony(&[ant("dev-a", Some(&creds)), ant("dev-b", None)], &[], None).unwrap_err());
        assert!(err.contains("ant dev-a has credentials and ant dev-b has none"), "{err}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_credentials_file_unreadable_or_half_written_fails_the_check_rather_than_being_skipped() {
        let dir = ants_test_support::scratch_dir("guard-torn").canonicalize().unwrap();
        let creds = issued(&dir, "a", "m1");
        let whole = std::fs::read_to_string(&creds).unwrap();
        let torn = dir.join("torn.creds");
        let check = |text: Option<&str>| {
            match text {
                Some(text) => std::fs::write(&torn, text).unwrap(),
                None => drop(std::fs::remove_file(&torn)),
            }
            one_colony(&[ant("dev-a", Some(&creds)), ant("dev-b", Some(&torn))], &[], None)
        };
        assert!(format!("{:#}", check(None).unwrap_err()).contains("cannot be read"));
        assert!(format!("{:#}", check(Some("")).unwrap_err()).contains("no user JWT"));
        let jwt = crate::auth::creds_jwt(&whole).unwrap();
        for cut in [10, jwt.len() / 2, jwt.len() - 3] {
            let text = whole.replacen(jwt, &jwt[..cut], 1);
            let err = format!("{:#}", check(Some(&text)).unwrap_err());
            assert!(err.contains("ant dev-b") && err.contains("torn.creds"), "cut at {cut}: {err}");
        }
        let seed = whole.lines().find(|line| line.starts_with("SU")).unwrap();
        let after_jwt = whole.find(jwt).unwrap() + jwt.len();
        for (text, says) in [
            (whole.replacen(seed, &seed[..seed.len() / 2], 1), "does not parse"),
            (whole[..after_jwt + 40].to_owned(), "no seed"),
            (whole.replacen(seed, &nkeys::KeyPair::new_user().seed().unwrap(), 1), "not of the user JWT's key"),
        ] {
            let err = format!("{:#}", check(Some(&text)).unwrap_err());
            assert!(err.contains("ant dev-b") && err.contains(says), "{says}: {err}");
        }
        check(Some(&whole)).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
