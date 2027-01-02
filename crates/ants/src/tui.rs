//! The independent chat's HTTP and SSE host.

mod forge;
mod host;
#[cfg(test)]
mod parity;

use std::io::IsTerminal;
use std::time::Duration;

use ants_tui::command;
use ants_tui::{
    catchup, chat_loop::Chat, colonies::Colonies, faces, home, hyperlinks, live, model::Model, mouse, terminal,
};
use anyhow::{Context, Result};
use chrono::Utc;

use crate::http::HttpApi;
use crate::remote::{Device, completion_config};

pub(crate) fn needs_terminal() -> Result<()> {
    anyhow::ensure!(
        std::io::stdin().is_terminal() && std::io::stdout().is_terminal(),
        "`ants chat` needs a terminal; use `ants inbox` or `ants thread list` in scripts"
    );
    Ok(())
}

pub(crate) async fn run(
    api: HttpApi,
    device: Device,
    active: Option<String>,
    compact: bool,
    since: Duration,
) -> Result<()> {
    needs_terminal()?;
    let mut active = active;
    let mut api = api;
    let mut device = device;
    let mut notice = None;
    loop {
        let config = completion_config()?;
        let names: Vec<String> = config
            .get("colonies")
            .and_then(toml::Value::as_table)
            .into_iter()
            .flat_map(|table| table.keys().cloned())
            .collect();
        let colonies = Colonies::of(names, active.as_deref(), active.is_some());
        let config_path = std::env::var_os("ANTS_CONFIG")
            .map(std::path::PathBuf::from)
            .or_else(|| std::env::home_dir().map(|home| home.join(".ants/config.toml")));
        let state = config_path.as_ref().map(|path| catchup::state_path(path, active.as_deref()));
        let kept = state.as_ref().map_or_else(|| Ok(catchup::ChatState::default()), |path| catchup::load(path))?;
        let mut model = Model::new(live::State::new(device.human.clone(), since), api.url().to_owned());
        model.data.credentials.holder = Some(ants_tui::credentials::Holder::Remote);
        model.data.home_remote = true;
        model.compact = compact;
        if let Some(notice) = notice.take() {
            model.notify(notice, ants_tui::model::Level::Error, Utc::now());
        }
        model.data.colonies = colonies;
        model.data.forge = forge(&config, active.as_deref());
        model.catchup.since = kept.ended;
        model.ui.tools = kept.tools;
        model.ui.channel_tabs = kept.channel_tabs;
        model.ui.fold.folds = kept.folds;
        model.ui.inline_images =
            config.get("cli").and_then(|cli| cli.get("inline_images")).and_then(toml::Value::as_bool).unwrap_or(false);
        let mouse = config.get("cli").and_then(|cli| cli.get("mouse")).and_then(toml::Value::as_bool).unwrap_or(true);
        let notify = match config.get("cli").and_then(|cli| cli.get("notify")).and_then(toml::Value::as_str) {
            Some("terminal") => terminal::Notify::Terminal,
            Some("off") => terminal::Notify::Off,
            _ => terminal::Notify::Bell,
        };
        model.data.looks = faces::Looks::of_terminal();
        model.load_history(
            state.as_ref().map(|path| path.with_file_name(catchup::scoped(command::HISTORY_FILE, active.as_deref()))),
        )?;
        let chat_state = state.clone().context("no chat config directory")?;
        let host = host::HttpHost::new(api.clone(), device.account.clone(), device.human.clone())
            .with_device(device.clone())
            .with_forge(model.data.forge.clone());
        let (mut screen, interaction, picker) = terminal_setup(
            mouse,
            model.ui.inline_images,
            terminal::screen,
            terminal::Session::open,
            ants_tui::images::picker,
        );
        let chat = Chat {
            host: host.with_images(picker),
            model,
            editor: edit,
            pager: page,
            state: Ok(chat_state),
            handover: None,
            attention: terminal::Attention::new(notify),
            home: home::Queue::default(),
            clipboard: None,
            mouse: mouse::Mouse::default(),
            hyperlinks: hyperlinks::supported(),
            switching: None,
        };
        let ran = Box::pin(chat.run(&mut screen, Vec::new())).await;
        drop(interaction);
        terminal::restore();
        if !matches!(ran, Ok(Some(_)))
            && let Some(path) = &state
        {
            catchup::keep(path, |kept| kept.ended = Some(Utc::now()))?;
        }
        match ran? {
            None => return Ok(()),
            Some(name) => {
                let switched = switch(&name, &mut api, &mut device, &mut active, |name| {
                    let target =
                        crate::remote::configured(Some(name), "server", false)?.context("colony has no service URL")?;
                    let path = crate::remote::configured_path(Some(name), "creds", false)?;
                    let next = crate::remote::device(path.as_deref(), Some(name))?;
                    let api = HttpApi::new(&target)?.with_device(next.jwt.clone(), next.key.clone());
                    Ok((api, next))
                });
                match switched {
                    Ok(()) => {}
                    Err(error) => notice = Some(format!("switching to {name}: {error:#}")),
                }
            }
        }
    }
}

fn terminal_setup<S, I>(
    mouse: bool,
    inline_images: bool,
    screen: impl FnOnce() -> S,
    session: impl FnOnce(bool) -> I,
    picker: impl FnOnce() -> ants_tui::images::Picker,
) -> (S, I, Option<ants_tui::images::Picker>) {
    let screen = screen();
    let session = session(mouse);
    (screen, session, inline_images.then(picker))
}

fn forge(config: &toml::Table, active: Option<&str>) -> Option<String> {
    let colony = active
        .and_then(|name| config.get("colonies")?.get(name))
        .and_then(|value| value.get("forge"))
        .and_then(toml::Value::as_str);
    colony.or_else(|| config.get("cli")?.get("forge")?.as_str()).map(str::to_owned)
}

fn switch(
    name: &str,
    api: &mut HttpApi,
    device: &mut Device,
    active: &mut Option<String>,
    resolve: impl FnOnce(&str) -> Result<(HttpApi, Device)>,
) -> Result<()> {
    let (next_api, next) = resolve(name)?;
    *api = next_api;
    *device = next;
    *active = Some(name.to_owned());
    Ok(())
}

fn edit(text: &str) -> Result<String> {
    let editor = std::env::var("VISUAL").or_else(|_| std::env::var("EDITOR")).unwrap_or_else(|_| "vi".into());
    let path = std::env::temp_dir().join(format!("ants-chat-{}", uuid::Uuid::new_v4()));
    std::fs::write(&path, text)?;
    let result = std::process::Command::new(editor).arg(&path).status().and_then(|status| {
        if status.success() {
            std::fs::read_to_string(&path)
        } else {
            Err(std::io::Error::other(format!("editor exited {status}")))
        }
    });
    std::fs::remove_file(path)?;
    Ok(result?)
}

fn page(text: &str) -> Result<()> {
    let pager = std::env::var("PAGER").unwrap_or_else(|_| "less".into());
    let mut child = std::process::Command::new(pager).stdin(std::process::Stdio::piped()).spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        use std::io::Write;
        stdin.write_all(text.as_bytes())?;
    }
    anyhow::ensure!(child.wait()?.success(), "pager failed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_image_support_is_queried_only_after_the_screen_and_session_open() {
        let calls = std::cell::RefCell::new(Vec::new());
        let (screen, session, picker) = terminal_setup(
            true,
            true,
            || {
                calls.borrow_mut().push("screen");
                1
            },
            |mouse| {
                assert!(mouse);
                calls.borrow_mut().push("session");
                2
            },
            || {
                calls.borrow_mut().push("picker");
                ants_tui::images::Picker::halfblocks()
            },
        );
        assert_eq!((screen, session), (1, 2));
        assert!(picker.is_some());
        assert_eq!(*calls.borrow(), ["screen", "session", "picker"]);

        calls.borrow_mut().clear();
        let (screen, session, picker) = terminal_setup(
            false,
            false,
            || {
                calls.borrow_mut().push("screen");
                3
            },
            |mouse| {
                assert!(!mouse);
                calls.borrow_mut().push("session");
                4
            },
            || panic!("disabled inline images must not query the terminal"),
        );
        assert_eq!((screen, session), (3, 4));
        assert!(picker.is_none());
        assert_eq!(*calls.borrow(), ["screen", "session"]);
    }

    #[test]
    fn forge_uses_the_selected_colony_then_the_cli_default() {
        let config = toml::from_str::<toml::Table>(
            "[cli]\nforge = 'https://default.test'\n[colonies.work]\nforge = 'https://work.test'\n[colonies.empty]",
        )
        .unwrap();
        assert_eq!(forge(&config, Some("work")).as_deref(), Some("https://work.test"));
        assert_eq!(forge(&config, Some("empty")).as_deref(), Some("https://default.test"));
        assert_eq!(forge(&config, None).as_deref(), Some("https://default.test"));
        assert_eq!(forge(&toml::Table::new(), Some("empty")), None);
    }

    #[test]
    fn a_failed_colony_switch_keeps_the_previous_api_device_and_active_name() {
        let make = |human: &str| Device {
            human: human.parse().unwrap(),
            account: "colony".into(),
            jwt: String::new(),
            key: nkeys::KeyPair::new_user(),
            path: std::path::PathBuf::new(),
        };
        let old = make("alice");
        let mut api = HttpApi::new("http://127.0.0.1:1").unwrap();
        let mut device = old.clone();
        let mut active = Some("old".to_string());
        let failed = switch("broken", &mut api, &mut device, &mut active, |_| anyhow::bail!("no credentials"));
        assert!(failed.unwrap_err().to_string().contains("no credentials"));
        assert_eq!(api.url(), "http://127.0.0.1:1");
        assert_eq!(device.human, old.human);
        assert_eq!(active.as_deref(), Some("old"));
        switch("new", &mut api, &mut device, &mut active, |name| {
            assert_eq!(name, "new");
            Ok((HttpApi::new("http://127.0.0.1:2").unwrap(), make("bob")))
        })
        .unwrap();
        assert_eq!(api.url(), "http://127.0.0.1:2");
        assert_eq!(device.human.as_str(), "bob");
        assert_eq!(active.as_deref(), Some("new"));
    }

    #[tokio::test]
    async fn chat_needs_a_terminal_before_it_connects() {
        if std::io::stdin().is_terminal() && std::io::stdout().is_terminal() {
            return;
        }
        let device = Device {
            human: "alice".parse().unwrap(),
            account: "colony".into(),
            jwt: String::new(),
            key: nkeys::KeyPair::new_user(),
            path: std::path::PathBuf::new(),
        };
        let result =
            Box::pin(run(HttpApi::new("http://127.0.0.1:1").unwrap(), device, None, false, Duration::from_secs(1)))
                .await;
        assert!(result.unwrap_err().to_string().contains("needs a terminal"));
    }
}
