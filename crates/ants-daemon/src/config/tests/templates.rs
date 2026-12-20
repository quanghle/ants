//! Templates and the ants added from them: the settings an added ant takes, `dispatch` and `trails` its own else its
//! template's, the checks on every load, and the requests the signer checks against its copy.

use super::*;
use crate::harness::FusionTier;

const TEMPLATE: &str = r#"
        nats = "nats://hub:4222"

        [[ant_template]]
        name = "worker"
        managers = ["lead"]
        max_ants = 2
        workdirs = [".", "src"]
        harnesses = ["copilot", "claude"]
        models = { "gpt-5" = "high" }
        max_daily_cost = 10.0
        pool_daily_cost = 15.0
        allow = ["read"]
        allow_sets = { build = ["execute:cargo build*"] }
        env = { A = "b" }

        [[ant]]
        name = "lead"
        workdir = "."
    "#;

const FUSION_TEMPLATE: &str = r#"
        human = "human"
        harness = "sdk"
        [harnesses.sdk]
        protocol = "copilot-sdk"
        command = "copilot"
        [[ant_template]]
        name = "worker"
        managers = ["lead"]
        max_ants = 3
        workdirs = ["."]
        harnesses = ["sdk"]
        models = { "gpt-5" = "high" }
        fusion_tiers = { "lead-a" = "high" }
        [[ant]]
        name = "lead"
        workdir = "."
        [[ant]]
        name = "lead-a"
        template = "worker"
        added_by = "lead"
        model = "auto"
        fusion_tier = "high"
        [[ant]]
        name = "lead-b"
        template = "worker"
        added_by = "lead"
        model = "gpt-5"
    "#;

fn with_ants(entries: &str) -> String {
    format!("{TEMPLATE}\n{entries}")
}

fn fusion_ant(loaded: &Loaded, name: &str) -> Ant {
    loaded.ants.iter().find(|a| a.name.as_str() == name).unwrap().clone()
}

fn fusion_settings(ant: Ant, loaded: &Loaded) -> ModelSettings {
    ant.into_config("nats://unused", &loaded.harnesses).unwrap().harness.model_settings
}

#[test]
fn an_ant_added_from_a_template_takes_its_settings_and_shares_its_pool() {
    let text = with_ants(
        r#"
            [[ant]]
            name = "lead-a"
            template = "worker"
            added_by = "lead"
            creds = "a.creds"
            model = "gpt-5"
            reasoning_effort = "medium"
            allow_sets = ["build"]
            max_daily_cost = 4.0

            [[ant]]
            name = "lead-b"
            template = "worker"
            added_by = "lead"
            workdir = "src"
            model = "gpt-5"
        "#,
    );
    let loaded = parse_all(&text).unwrap();
    let a = loaded.ants.iter().find(|a| a.name.as_str() == "lead-a").unwrap();
    assert_eq!(
        (a.workdir.clone(), a.creds.clone()),
        (manifest_dir().canonicalize().unwrap(), Some(manifest_dir().join("a.creds")))
    );
    assert_eq!(
        (a.harness.as_deref(), a.model.as_deref(), a.reasoning_effort.as_deref()),
        (Some("copilot"), Some("gpt-5"), Some("medium"))
    );
    assert_eq!(
        (a.allow.clone(), a.env.len(), a.max_daily_cost),
        (vec!["read".to_owned(), "execute:cargo build*".to_owned()], 1, Some(4.0))
    );
    assert_eq!((a.escalate_to.clone(), a.nats.as_deref()), (vec!["lead".parse().unwrap()], Some("nats://hub:4222")));
    let pool = a.pool.clone().unwrap();
    assert_eq!((pool.template.as_str(), pool.daily_cost, pool.daily_tokens), ("worker", Some(15.0), None));
    assert_eq!(pool.members.get(), ["lead-a".parse::<UserId>().unwrap(), "lead-b".parse().unwrap()]);
    let b = loaded.ants.iter().find(|a| a.name.as_str() == "lead-b").unwrap();
    assert_eq!((b.workdir.clone(), b.max_daily_cost), (manifest_dir().join("src").canonicalize().unwrap(), Some(10.0)));
    assert!(loaded.ants.iter().find(|a| a.name.as_str() == "lead").unwrap().pool.is_none());
    assert_eq!(config(a.clone()).unwrap().spending.pool, Some(pool));

    let summary = Summary::parse(&text, &manifest_dir().join("config.toml"), Path::new("/home")).unwrap();
    assert_eq!(summary.caps[&"lead-b".parse::<UserId>().unwrap()].daily_cost, Some(10.0), "the template's ceiling");
}

#[test]
fn an_ant_added_from_a_template_is_checked_against_it_on_every_load() {
    let entry = r#"
            [[ant]]
            name = "lead-a"
            template = "worker"
            added_by = "lead"
            model = "gpt-5"
            max_daily_cost = 8.0
        "#;
    parse_all(&with_ants(entry)).unwrap();
    let tightened = with_ants(entry).replace("max_daily_cost = 10.0", "max_daily_cost = 5.0");
    let err = format!("{:#}", parse_all(&tightened).unwrap_err());
    assert!(err.contains("ant lead-a: max_daily_cost 8 is above 5, the ceiling of template worker"), "{err}");

    for (change, error) in [
        (("model = \"gpt-5\"", "model = \"gpt-5\"\nenv = { B = \"c\" }"), "ant lead-a: env comes from template worker"),
        (("model = \"gpt-5\"", "model = \"gpt-5\"\nreasoning_effort = \"max\""), "reasoning_effort max is above high"),
        (("template = \"worker\"", "template = \"other\""), "ant lead-a: no [[ant_template]] named other"),
        (("added_by = \"lead\"", ""), "added_by must name the manager ant"),
        (("added_by = \"lead\"", "added_by = \"boss\""), "name lead-a does not fit name_pattern"),
        (("template = \"worker\"", ""), "added_by and allow_sets are for an ant added from a template"),
    ] {
        let err = format!("{:#}", parse_all(&with_ants(&entry.replace(change.0, change.1))).unwrap_err());
        assert!(err.contains(error), "{err}");
    }
    let err =
        format!("{:#}", parse_all(&with_ants(entry).replace("max_ants = 2", "max_ants = 2\nmax_ant = 3")).unwrap_err());
    assert!(err.contains("unknown field `max_ant`"), "{err}");
    let err = format!("{:#}", parse_all(&with_ants(entry).replace("max_ants = 2", "max_ants = 0")).unwrap_err());
    assert!(err.contains("ant template worker: 1 ants are added from it, more than its max_ants of 0"), "{err}");
    let err = format!("{:#}", parse_here("[[ant]]\nname = \"dev-a\"\n").unwrap_err());
    assert!(err.contains("ant dev-a: workdir is missing"), "{err}");
}

#[test]
fn copilot_fusion_is_approved_for_one_exact_worker() {
    let text = FUSION_TEMPLATE;
    let (ant, settings) = (fusion_ant, fusion_settings);
    let loaded = parse_all(text).unwrap();
    assert_eq!(settings(ant(&loaded, "lead-a"), &loaded).fusion_tier, Some(FusionTier::High));
    assert_eq!(
        settings(ant(&loaded, "lead-b"), &loaded),
        ModelSettings { model: Some("gpt-5".into()), ..Default::default() }
    );

    let loaded = parse_all(&text.replace(r#"model = "auto""#, r#"model = "fusion""#)).unwrap();
    let a = settings(ant(&loaded, "lead-a"), &loaded);
    assert_eq!((a.model.as_deref(), a.fusion_tier), (Some("fusion"), Some(FusionTier::High)));
    let e = format!("{:#}", parse_all(&text.replace(r#"model = "auto""#, "")).unwrap_err());
    assert!(e.contains("ant lead-a: pick a model of template worker"), "{e}");
    let empty = text
        .replace(r#"models = { "gpt-5" = "high" }"#, "")
        .replace(r#"model = "auto""#, "")
        .replace(r#"fusion_tier = "high""#, "")
        .replace(r#"model = "gpt-5""#, "");
    let loaded = parse_all(&empty).unwrap();
    assert_eq!(
        settings(ant(&loaded, "lead-a"), &loaded),
        ModelSettings::default(),
        "the grant alone keeps the harness default, without activating auto"
    );
    let with_tier = empty.replacen(r#"added_by = "lead""#, "added_by = \"lead\"\nfusion_tier = \"high\"", 1);
    let loaded = parse_all(&with_tier).unwrap();
    let local = ant(&loaded, "lead-a");
    assert_eq!(local.fusion_tier, Some(FusionTier::High));
    assert_eq!(
        settings(local.clone(), &loaded),
        ModelSettings::default(),
        "a matching local tier alone is not a model"
    );
    let shared = crate::profile::shared::Roles::default().overlay(local);
    assert_eq!(settings(shared, &loaded), ModelSettings::default());
    let loaded =
        parse_all(&empty.replacen(r#"added_by = "lead""#, "added_by = \"lead\"\nmodel = \"auto\"", 1)).unwrap();
    assert_eq!(
        settings(ant(&loaded, "lead-a"), &loaded),
        ModelSettings { model: Some("auto".into()), fusion_tier: Some(FusionTier::High), ..Default::default() }
    );
    let e = format!(
        "{:#}",
        parse_all(&text.replace(r#"model = "auto""#, "").replace(r#"fusion_tier = "high""#, "")).unwrap_err()
    );
    assert!(e.contains("ant lead-a: pick a model of template worker"), "{e}");
    let named = text.replace(r#"model = "auto""#, r#"model = "gpt-5""#).replace(r#"fusion_tier = "high""#, "");
    let loaded = parse_all(&named).unwrap();
    assert_eq!(
        settings(ant(&loaded, "lead-a"), &loaded),
        ModelSettings { model: Some("gpt-5".into()), fusion_tier: Some(FusionTier::High), ..Default::default() }
    );
    for tier in ["max", "standard"] {
        let e = format!(
            "{:#}",
            parse_all(&text.replace(r#"fusion_tier = "high""#, &format!("fusion_tier = \"{tier}\""))).unwrap_err()
        );
        assert!(e.contains("ant lead-a") && e.contains("approved: high"), "{e}");
    }
    let effort = text.replace(r#"fusion_tier = "high""#, "fusion_tier = \"high\"\nreasoning_effort = \"high\"");
    let e = format!("{:#}", parse_all(&effort).unwrap_err());
    assert!(e.contains("does not list reasoning_effort for model auto"), "{e}");
    let sibling = text.replace("model = \"gpt-5\"\n    ", "model = \"auto\"\n    ");
    let e = format!("{:#}", parse_all(&sibling).unwrap_err());
    assert!(e.contains("ant lead-b: model auto is not in the models"), "{e}");
    let revoked = text.replace(r#"fusion_tiers = { "lead-a" = "high" }"#, "");
    let e = format!("{:#}", parse_all(&revoked).unwrap_err());
    assert!(e.contains("ant lead-a: model auto is not in the models"), "{e}");
    let tier = text.replace("model = \"gpt-5\"\n    ", "model = \"gpt-5\"\n        fusion_tier = \"high\"\n    ");
    let e = format!("{:#}", parse_all(&tier).unwrap_err());
    assert!(e.contains("ant lead-b: fusion_tier high is not approved") && e.contains("approved: none"), "{e}");
    let acp = text
        .replace(r#"harness = "sdk""#, r#"harness = "copilot""#)
        .replace(r#"harnesses = ["sdk"]"#, r#"harnesses = ["copilot"]"#);
    let e = format!("{:#}", parse_all(&acp).unwrap_err());
    assert!(e.contains("fusion_tier requires protocol copilot-sdk"), "{e}");
}

#[test]
fn copilot_fusion_bounds_manager_requests_and_fallbacks() {
    let text = FUSION_TEMPLATE;
    let (ant, settings) = (fusion_ant, fusion_settings);
    let fallback = text.replace(
        r#"fusion_tiers = { "lead-a" = "high" }"#,
        "fusion_tiers = { \"lead-a\" = \"high\" }\nfallback = [\":gpt-5\"]",
    );
    let loaded = parse_all(&fallback).unwrap();
    let config = ant(&loaded, "lead-a").into_config("nats://unused", &loaded.harnesses).unwrap();
    assert_eq!(config.harness.model_settings.fusion_tier, Some(FusionTier::High));
    assert_eq!(
        config.harness.fallbacks[0].settings,
        ModelSettings { model: Some("gpt-5".into()), ..Default::default() }
    );

    let rollback = text
        .replace("fusion_tiers = { \"lead-a\" = \"high\" }", "")
        .replace("model = \"auto\"", "model = \"gpt-5\"")
        .replace("fusion_tier = \"high\"", "");
    let loaded = parse_all(&rollback).unwrap();
    for name in ["lead-a", "lead-b"] {
        assert_eq!(
            settings(ant(&loaded, name), &loaded),
            ModelSettings { model: Some("gpt-5".into()), ..Default::default() }
        );
    }

    let loaded = parse_all(text).unwrap();
    let manager = "lead".parse().unwrap();
    for (name, model, expected) in
        [("lead-a", "auto", true), ("lead-a", "fusion", true), ("lead-b", "auto", false), ("lead-b", "fusion", false)]
    {
        let name = name.parse().unwrap();
        let request = Request { model: Some(model.into()), ..Request::default() };
        assert_eq!(loaded.templates[0].resolve(&manager, &name, &request).is_ok(), expected, "{name}: {model}");
    }
    let new = "lead-c".parse().unwrap();
    let request = Request { model: Some("auto".into()), ..Request::default() };
    assert!(
        loaded
            .check_request(&manager, &new, "worker", &request)
            .unwrap_err()
            .to_string()
            .contains("model auto is not in")
    );
    assert!(
        loaded
            .check_request(&manager, &new, "worker", &Request { model: Some("gpt-5".into()), ..Request::default() })
            .is_ok()
    );
    let unknown = serde_json::from_value::<Request>(serde_json::json!({ "model": "auto", "fusion_tier": "high" }));
    assert!(unknown.unwrap_err().to_string().contains("unknown field `fusion_tier`"));
}

#[test]
fn copilot_fusion_revokes_reload_and_stale_shared_models() {
    let text = FUSION_TEMPLATE;
    let (ant, settings) = (fusion_ant, fusion_settings);
    let manager = "lead".parse().unwrap();
    let named = text.replace(r#"model = "auto""#, r#"model = "gpt-5""#).replace(r#"fusion_tier = "high""#, "");
    let loaded = parse_all(&named).unwrap();
    let roles = crate::profile::shared::Roles { model: Some("auto".into()), ..Default::default() };
    let approved = roles.clone().overlay(ant(&loaded, "lead-a"));
    assert_eq!(settings(approved, &loaded).fusion_tier, Some(FusionTier::High));
    let sibling = roles.clone().overlay(ant(&loaded, "lead-b"));
    let e = format!("{:#}", sibling.into_config("nats://unused", &loaded.harnesses).unwrap_err());
    assert!(e.contains("model auto is not in the models of template worker"), "{e}");
    let revoked = named.replace(r#"fusion_tiers = { "lead-a" = "high" }"#, "");
    let loaded = parse_all(&revoked).unwrap();
    let stale = roles.overlay(ant(&loaded, "lead-a"));
    let e = format!("{:#}", stale.into_config("nats://unused", &loaded.harnesses).unwrap_err());
    assert!(e.contains("model auto is not in the models of template worker"), "{e}");
    assert_eq!(
        settings(ant(&loaded, "lead-a"), &loaded),
        ModelSettings { model: Some("gpt-5".into()), ..Default::default() }
    );

    let dir = ants_test_support::scratch_dir("config-signer-fusion").canonicalize().unwrap();
    let path = dir.join("config.toml");
    let file = text.replace("workdirs = [\".\"]", &format!("workdirs = [{}]", toml_string(&dir.to_string_lossy())));
    std::fs::write(&path, &file).unwrap();
    let loaded = load(&path).unwrap();
    assert_eq!(settings(ant(&loaded, "lead-a"), &loaded).fusion_tier, Some(FusionTier::High));
    let templates = signer_templates(&path).unwrap();
    let own = "lead-a".parse().unwrap();
    let sibling = "lead-b".parse().unwrap();
    let request = Request { model: Some("auto".into()), ..Request::default() };
    assert_eq!(templates[0].resolve(&manager, &own, &request).unwrap().fusion_tier, Some(FusionTier::High));
    assert!(templates[0].resolve(&manager, &sibling, &request).is_err());
    std::fs::write(&path, file.replace(r#"fusion_tiers = { "lead-a" = "high" }"#, "")).unwrap();
    let e = format!("{:#}", load(&path).unwrap_err());
    assert!(e.contains("ant lead-a: model auto is not in the models"), "{e}");
    assert_eq!(
        settings(ant(&loaded, "lead-a"), &loaded).fusion_tier,
        Some(FusionTier::High),
        "a rejected reload keeps the previous grant live"
    );
    let rollback = file
        .replace(r#"fusion_tiers = { "lead-a" = "high" }"#, "")
        .replace(r#"model = "auto""#, r#"model = "gpt-5""#)
        .replace(r#"fusion_tier = "high""#, "");
    std::fs::write(&path, rollback).unwrap();
    let loaded = load(&path).unwrap();
    for name in ["lead-a", "lead-b"] {
        assert_eq!(
            settings(ant(&loaded, name), &loaded),
            ModelSettings { model: Some("gpt-5".into()), ..Default::default() }
        );
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn copilot_fusion_rejects_stale_shared_models_and_effort_without_disabling_local_config() {
    let named = FUSION_TEMPLATE.replace(r#"model = "auto""#, r#"model = "gpt-5""#);
    let loaded = parse_all(&named).unwrap();
    let local = fusion_ant(&loaded, "lead-a");
    assert_eq!(fusion_settings(local.clone(), &loaded).model.as_deref(), Some("gpt-5"));
    assert_eq!(fusion_settings(local.clone(), &loaded).fusion_tier, Some(FusionTier::High));
    let default = crate::profile::shared::Roles::default().overlay(local.clone());
    let e = format!("{:#}", default.into_config("nats://unused", &loaded.harnesses).unwrap_err());
    assert!(e.contains("ant lead-a: pick a model of template worker"), "{e}");
    assert_eq!(fusion_settings(local, &loaded).model.as_deref(), Some("gpt-5"));

    let listed = named.replace(r#""gpt-5" = "high""#, r#""gpt-5" = "high", "auto" = "high""#);
    let loaded = parse_all(&listed).unwrap();
    let old = crate::profile::shared::Roles {
        model: Some("auto".into()),
        reasoning_effort: Some("high".into()),
        ..Default::default()
    };
    let effective = old.clone().overlay(fusion_ant(&loaded, "lead-a"));
    assert_eq!(fusion_settings(effective, &loaded).reasoning_effort.as_deref(), Some("high"));
    let lowered = listed.replace(r#""auto" = "high""#, r#""auto" = "medium""#);
    let loaded = parse_all(&lowered).unwrap();
    let effective = old.clone().overlay(fusion_ant(&loaded, "lead-a"));
    let e = format!("{:#}", effective.into_config("nats://unused", &loaded.harnesses).unwrap_err());
    assert!(e.contains("reasoning_effort high is above medium"), "{e}");
    let loaded = parse_all(&named).unwrap();
    let effective = old.overlay(fusion_ant(&loaded, "lead-a"));
    let e = format!("{:#}", effective.into_config("nats://unused", &loaded.harnesses).unwrap_err());
    assert!(e.contains("does not list reasoning_effort for model auto"), "{e}");
    assert_eq!(fusion_settings(fusion_ant(&loaded, "lead-a"), &loaded).model.as_deref(), Some("gpt-5"));
}

#[test]
fn an_ant_added_from_a_template_takes_its_fallbacks_less_its_own_harness_and_model() {
    let entries = r#"
            [[ant]]
            name = "lead-a"
            template = "worker"
            added_by = "lead"
            model = "gpt-5"

            [[ant]]
            name = "lead-b"
            template = "worker"
            added_by = "lead"
            harness = "claude"
            model = "gpt-5"
        "#;
    let text = with_ants(entries).replace("env = {", "fallback = [\"copilot\", \":gpt-5\", \"claude:gpt-5\"]\nenv = {");
    let loaded = parse_all(&text).unwrap();
    let names = |ant: &str| {
        let ant = loaded.ants.iter().find(|a| a.name.as_str() == ant).unwrap().clone();
        assert_eq!(ant.fallback, ["copilot", ":gpt-5", "claude:gpt-5"]);
        let config = ant.into_config("nats://unused", &loaded.harnesses).unwrap();
        config.harness.fallbacks.iter().map(crate::limits::fallback::Fallback::name).collect::<Vec<_>>()
    };
    assert_eq!(names("lead-a"), ["copilot", "claude:gpt-5"], ":gpt-5 is copilot:gpt-5, the ant's own");
    assert_eq!(names("lead-b"), ["copilot"], "claude:gpt-5, its own, twice");

    let err = format!("{:#}", parse_all(&text.replace("fallback = [\"copilot\"", "fallback = [\"vim\"")).unwrap_err());
    assert!(err.contains("ant template worker: fallback \"vim\": unknown harness \"vim\""), "{err}");
    let set = with_ants(entries).replace("harness = \"claude\"", "fallback = [\"claude\"]");
    let err = format!("{:#}", parse_all(&set).unwrap_err());
    assert!(err.contains("ant lead-b: fallback comes from template worker"), "{err}");
}

#[test]
fn an_ants_tools_override_its_harness_and_fallbacks() {
    let ant = |tools: &str, fallback: &str| {
        let text = format!(
            "[[ant]]\nname = \"dev-a\"\nworkdir = \".\"\nharness = \"claude\"\n{tools}\nfallback = [{fallback}]"
        );
        let loaded = parse_all(&text)?;
        loaded.ants[0].clone().into_config("nats://unused", &loaded.harnesses)
    };
    let config = ant("tools = \"ask\"", "\"codex\"").unwrap();
    assert_eq!(config.harness.harness.mode.as_deref(), Some("auto"));
    assert_eq!(config.harness.fallbacks[0].harness.mode.as_deref(), Some("agent"));
    assert!(!config.harness.fallbacks[0].harness.bypasses_permissions());
    let config = ant("", "\"codex\"").unwrap();
    assert_eq!(config.harness.harness.mode.as_deref(), Some("bypassPermissions"), "auto-approve by default");

    let err = format!("{:#}", ant("tools = \"ask\"", "\"antigravity\"").unwrap_err());
    assert!(err.contains("ant dev-a: fallback \"antigravity\": harness antigravity runs its tools unasked"), "{err}");
    let err = format!("{:#}", ant("tools = \"never\"", "").unwrap_err());
    assert!(err.contains("tools"), "{err}");
}

#[test]
fn the_signer_reads_only_the_templates_and_checks_requests_against_its_copy() {
    let dir = ants_test_support::scratch_dir("config-signer").canonicalize().unwrap();
    std::fs::create_dir(dir.join("src")).unwrap();
    let path = dir.join("config.toml");
    // Workdirs of the managers' machines need not exist on the signer's, nor harnesses be defined.
    let text = with_ants("[[ant]]\nname = \"lead-a\"\ntemplate = \"worker\"\nadded_by = \"lead\"\nmodel = \"gpt-5\"\n")
        .replace("workdirs = [\".\", \"src\"]", "workdirs = [\"src\", \"elsewhere\"]")
        .replace("harnesses = [\"copilot\", \"claude\"]", "harnesses = [\"other\"]");
    std::fs::write(&path, &text).unwrap();
    let templates = signer_templates(&path).unwrap();
    assert_eq!(templates.len(), 1);
    assert_eq!(templates[0].workdirs, [dir.join("src"), dir.join("elsewhere")]);
    let (lead, name): (UserId, UserId) = ("lead".parse().unwrap(), "lead-b".parse().unwrap());
    let request: Request = serde_json::from_str(r#"{"model": "gpt-5", "prompt_timeout": "10m"}"#).unwrap();
    let same = |dir: &Path| Ok(dir.to_owned());
    let ant = templates[0].resolve_with(&lead, &name, &request, same).unwrap();
    assert_eq!((ant.workdir, ant.prompt_timeout), (dir.join("src"), Duration::from_mins(10)));
    let elsewhere = Request { workdir: Some(dir.join("elsewhere")), ..request.clone() };
    templates[0].resolve_with(&lead, &name, &elsewhere, same).unwrap();
    let back: Request = serde_json::from_str(&serde_json::to_string(&request).unwrap()).unwrap();
    assert_eq!(back, request, "a request goes over the wire as JSON");

    assert_eq!(template_of(&path, &"lead-a".parse().unwrap()).unwrap().as_deref(), Some("worker"));
    assert_eq!(template_of(&path, &lead).unwrap(), None);
    assert!(template_of(&path, &name).is_err());
    std::fs::write(&path, format!("{text}\n{}", TEMPLATE.split("[[ant]]").next().unwrap().replace("nats =", "x =")))
        .unwrap();
    let err = format!("{:#}", signer_templates(&path).unwrap_err());
    assert!(err.contains("ant template worker is listed twice"), "{err}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn added_ants_never_add_ants() {
    let entry = r#"
            [[ant]]
            name = "lead-a"
            template = "worker"
            added_by = "lead"
            model = "gpt-5"
        "#;
    let as_manager = with_ants(entry).replace("managers = [\"lead\"]", "managers = [\"lead\", \"lead-a\"]");
    let err = format!("{:#}", parse_all(&as_manager).unwrap_err());
    assert!(err.contains("manager lead-a was added from a template; added ants never add ants"), "{err}");
    let nested = format!(
        "{}\n{}",
        with_ants(entry),
        entry
            .replace("name = \"lead-a\"", "name = \"lead-a-x\"")
            .replace("added_by = \"lead\"", "added_by = \"lead-a\"")
    );
    let err = format!("{:#}", parse_all(&nested).unwrap_err());
    assert!(err.contains("added_by names lead-a, itself added from a template"), "{err}");
}

#[test]
fn a_request_is_checked_and_its_entry_loads_as_the_ant_checked() {
    let loaded = parse_all(&with_ants("")).unwrap();
    let (lead, name): (UserId, UserId) = ("lead".parse().unwrap(), "lead-docs".parse().unwrap());
    let request = Request {
        workdir: Some("src".into()),
        model: Some("gpt-5".to_owned()),
        reasoning_effort: Some("high".to_owned()),
        harness: Some("claude".to_owned()),
        allow_sets: vec!["build".to_owned()],
        capabilities: Some(vec!["docs".to_owned()]),
        whoami: Some("Write \"docs\".".to_owned()),
        max_daily_cost: Some(2.5),
        max_thread_tokens: Some(500),
        max_harnesses: Some(1),
        prompt_timeout: Some(Duration::from_mins(10)),
        stall_report: Some(Duration::from_mins(3)),
        stall_cancel: Some(Duration::from_mins(6)),
        max_tool_calls: Some(40),
        ..Request::default()
    };
    let checked = loaded.check_request(&lead, &name, "worker", &request).unwrap();
    let entry = template_entry(&name, "worker", &lead, Some(Path::new("docs.creds")), &request).unwrap();
    let reloaded = parse_all(&with_ants(&entry)).unwrap();
    let ant = reloaded.ants.into_iter().find(|a| a.name == name).unwrap();
    assert_eq!(
        ant,
        Ant {
            creds: Some(manifest_dir().join("docs.creds")),
            nats: Some("nats://hub:4222".to_owned()),
            pool: ant.pool.clone(),
            human: Some(ants_test_support::human()),
            ..checked
        }
    );

    for (manager, name, template, error) in [
        ("lead", "lead-docs", "other", "no ant template other (the config file has: worker)"),
        ("boss", "boss-docs", "worker", "boss is not among the managers of template worker"),
        ("lead", "lead", "worker", "the config file already lists lead"),
        ("lead", "dev-docs", "worker", "does not fit name_pattern"),
    ] {
        let err =
            loaded.check_request(&manager.parse().unwrap(), &name.parse().unwrap(), template, &request).unwrap_err();
        assert!(err.to_string().contains(error), "{err}");
    }
    let full = parse_all(&format!("{}\n{entry}\n{}", with_ants(""), entry.replace("lead-docs", "lead-more"))).unwrap();
    let err = full.check_request(&lead, &"lead-x".parse().unwrap(), "worker", &request).unwrap_err().to_string();
    assert!(err.contains("template worker has 2 ants already, its max_ants"), "{err}");
    let listed = with_ants(&entry).replace("managers = [\"lead\"]", "managers = [\"lead\", \"lead-docs\"]");
    let err = format!("{:#}", parse_all(&listed).unwrap_err());
    assert!(err.contains("manager lead-docs was added from a template"), "{err}");
}

#[test]
fn the_turn_budget_is_the_ant_s_else_its_template_s_else_the_top_level_one() {
    let text = |top: &str, template: &str| {
        format!(
            "{top}\nsage = \"system-sage\"\n[[ant_template]]\nname = \"worker\"\nmanagers = [\"lead\"]\nmax_ants = 2\n\
             workdirs = [\".\"]\nharnesses = [\"copilot\"]\n{template}\n\
             [[ant]]\nname = \"lead\"\nworkdir = \".\"\n\
             [[ant]]\nname = \"dev-a\"\nworkdir = \".\"\nturn_budget = 3\n\
             [[ant]]\nname = \"lead-a\"\ntemplate = \"worker\"\nadded_by = \"lead\"\n"
        )
    };
    let budgets = |text: &str| {
        let ants = parse_all(text).unwrap().ants;
        let budget = |ant: &Ant| config(ant.clone()).unwrap().policy.escalation.turn_budget;
        ants.iter().map(|ant| (ant.name.as_str().to_owned(), ant.turn_budget, budget(ant))).collect::<Vec<_>>()
    };
    let own = |name: &str, set: Option<u32>, budget: u32| (name.to_owned(), set, budget);
    assert_eq!(
        budgets(&text("", "")),
        [
            own("lead", None, ants_proto::DEFAULT_TURN_BUDGET),
            own("dev-a", Some(3), 3),
            own("lead-a", None, ants_proto::DEFAULT_TURN_BUDGET),
            own("system-messenger", None, ants_proto::DEFAULT_TURN_BUDGET),
            own("system-sage", None, ants_proto::DEFAULT_TURN_BUDGET),
        ],
        "unset everywhere: 8"
    );
    assert_eq!(
        budgets(&text("turn_budget = 20", "")),
        [
            own("lead", Some(20), 20),
            own("dev-a", Some(3), 3),
            own("lead-a", Some(20), 20),
            own("system-messenger", Some(20), 20),
            own("system-sage", Some(20), 20),
        ],
        "the top-level one reaches every ant setting none, the built-in ones too"
    );
    let templated = budgets(&text("turn_budget = 20", "turn_budget = 5"));
    assert_eq!(templated[2], own("lead-a", Some(5), 5), "the template's over the top-level one");
    assert_eq!(templated[0], own("lead", Some(20), 20));

    for (top, template, ant) in [("turn_budget = 0", "", ""), ("", "turn_budget = 0", ""), ("", "", "turn_budget = 0")]
    {
        let text = text(top, template).replace("turn_budget = 3", ant);
        let e = format!("{:#}", parse_all(&text).unwrap_err());
        assert!(e.contains("turn_budget must be at least 1"), "{e}");
    }
}

#[test]
fn max_held_is_the_ant_s_else_its_template_s_else_the_top_level_one_else_no_cap() {
    let text = |top: &str, template: &str, ant: &str| {
        format!(
            "{top}\nsage = \"system-sage\"\n[[ant_template]]\nname = \"worker\"\nmanagers = [\"lead\"]\nmax_ants = 2\n\
             workdirs = [\".\"]\nharnesses = [\"copilot\"]\n{template}\n\
             [[ant]]\nname = \"lead\"\nworkdir = \".\"\n\
             [[ant]]\nname = \"dev-a\"\nworkdir = \".\"\n{ant}\n\
             [[ant]]\nname = \"lead-a\"\ntemplate = \"worker\"\nadded_by = \"lead\"\n"
        )
    };
    let caps = |text: &str| {
        let ants = parse_all(text).unwrap().ants;
        let held = |name: &str| {
            let ant = ants.iter().find(|a| a.name.as_str() == name).unwrap();
            let settings = config(ant.clone()).unwrap().dispatching();
            assert_eq!(settings.max_held, ant.max_held.map(|n| n as usize));
            settings.max_held
        };
        (held("lead"), held("dev-a"), held("lead-a"))
    };
    assert_eq!(caps(&text("", "", "")), (None, None, None), "unset everywhere: no cap");
    assert_eq!(caps(&text("max_held = 4", "", "")), (Some(4), Some(4), Some(4)), "the top-level one");
    assert_eq!(caps(&text("max_held = 4", "max_held = 3", "max_held = 2")), (Some(4), Some(2), Some(3)));
    let added =
        text("max_held = 4", "max_held = 3", "").replace("added_by = \"lead\"", "added_by = \"lead\"\nmax_held = 1");
    assert_eq!(caps(&added).2, Some(1), "an added ant's own key over its template's");

    for (top, template, ant) in [("max_held = 0", "", ""), ("", "max_held = 0", ""), ("", "", "max_held = 0")] {
        let e = format!("{:#}", parse_all(&text(top, template, ant)).unwrap_err());
        assert!(e.contains("max_held must be at least 1"), "{e}");
    }
}

#[test]
fn max_building_and_max_parked_on_review_are_an_added_ant_s_else_its_template_s_else_the_default() {
    let text = |template: &str, ant: &str| {
        format!(
            "sage = \"system-sage\"\n[[ant_template]]\nname = \"worker\"\nmanagers = [\"lead\"]\nmax_ants = 2\n\
             workdirs = [\".\"]\nharnesses = [\"copilot\"]\n{template}\n\
             [[ant]]\nname = \"lead\"\nworkdir = \".\"\n\
             [[ant]]\nname = \"lead-a\"\ntemplate = \"worker\"\nadded_by = \"lead\"\n{ant}\n"
        )
    };
    let slots = |text: &str| {
        let ants = parse_all(text).unwrap().ants;
        let ant = ants.iter().find(|a| a.name.as_str() == "lead-a").unwrap();
        let settings = config(ant.clone()).unwrap().dispatching();
        (settings.max_building, settings.max_parked_on_review)
    };
    let default = (crate::tasks::dispatch::DEFAULT_MAX_BUILDING, crate::tasks::dispatch::DEFAULT_MAX_PARKED_ON_REVIEW);
    assert_eq!(slots(&text("", "")), default);
    assert_eq!(slots(&text("max_building = 2\nmax_parked_on_review = 1", "")), (2, 1), "the template's");
    assert_eq!(
        slots(&text("max_building = 2\nmax_parked_on_review = 1", "max_building = 3\nmax_parked_on_review = 5")),
        (3, 5),
        "an added ant's own keys over its template's"
    );
}

#[test]
fn an_added_ant_dispatches_as_it_says_else_as_its_template_says() {
    let text = |template: &str, ant: &str| {
        format!(
            "[[ant_template]]\nname = \"worker\"\nmanagers = [\"lead\"]\nmax_ants = 2\nworkdirs = [\".\"]\n\
             harnesses = [\"copilot\"]\n{template}\n\
             [[ant]]\nname = \"lead\"\nworkdir = \".\"\n\
             [[ant]]\nname = \"lead-a\"\ntemplate = \"worker\"\nadded_by = \"lead\"\n{ant}\n"
        )
    };
    let dispatch = |text: &str| {
        let ants = parse_all(text).unwrap().ants;
        ants.iter().find(|a| a.name.as_str() == "lead-a").unwrap().dispatch
    };
    assert!(dispatch(&text("", "")), "unset everywhere: on");
    assert!(!dispatch(&text("dispatch = false", "")), "the template's");
    assert!(dispatch(&text("dispatch = false", "dispatch = true")), "the ant's own over its template's");
    assert!(!dispatch(&text("dispatch = true", "dispatch = false")));
}

#[test]
fn an_added_ant_needs_trails_as_it_says_else_as_its_template_says() {
    use ants_proto::TrailRule::{Optional, Required};
    let text = |template: &str, ant: &str| {
        format!(
            "[[ant_template]]\nname = \"worker\"\nmanagers = [\"lead\"]\nmax_ants = 2\nworkdirs = [\".\"]\n\
             harnesses = [\"copilot\"]\n{template}\n\
             [[ant]]\nname = \"lead\"\nworkdir = \".\"\n{ant}\n\
             [[ant]]\nname = \"lead-a\"\ntemplate = \"worker\"\nadded_by = \"lead\"\n{ant}\n"
        )
    };
    let trails = |text: &str| {
        let ants = parse_all(text).unwrap().ants;
        let of = |name: &str| ants.iter().find(|a| a.name.as_str() == name).unwrap().trails;
        (of("lead"), of("lead-a"))
    };
    assert_eq!(trails(&text("", "")), (Required, Required), "unset everywhere: required");
    assert_eq!(trails(&text("trails = \"optional\"", "")), (Required, Optional), "the template's");
    assert_eq!(trails(&text("trails = \"optional\"", "trails = \"required\"")), (Required, Required));
    assert_eq!(trails(&text("", "trails = \"optional\"")), (Optional, Optional), "the ant's own");
    let e = format!("{:#}", parse_all(&text("", "trails = \"sometimes\"")).unwrap_err());
    assert!(e.contains("sometimes"), "{e}");
}

#[test]
fn an_ant_added_from_a_template_takes_the_templates_worktree_cap() {
    let entry = r#"
            [[ant]]
            name = "lead-a"
            template = "worker"
            added_by = "lead"
            model = "gpt-5"
        "#;
    let cap = |text: &str| {
        parse_all(text).map(|loaded| loaded.ants.iter().find(|a| a.name.as_str() == "lead-a").unwrap().worktree_cap)
    };
    assert_eq!(cap(&with_ants(entry)).unwrap(), 100 << 30, "100GB when the template sets none");
    let capped = with_ants(entry).replace("env = {", "worktree_cap = \"20GB\"\nenv = {");
    assert_eq!(cap(&capped).unwrap(), 20 << 30);
    let err = format!("{:#}", cap(&with_ants(entry).replace("env = {", "worktree_cap = 0\nenv = {")).unwrap_err());
    assert!(err.contains("ant template worker: worktree_cap must be more than 0"), "{err}");
    let own = with_ants(entry).replace("model = \"gpt-5\"", "model = \"gpt-5\"\nworktree_cap = \"1GB\"");
    let err = format!("{:#}", cap(&own).unwrap_err());
    assert!(err.contains("ant lead-a: worktree_cap comes from template worker"), "{err}");
}
