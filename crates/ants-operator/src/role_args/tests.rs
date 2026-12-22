//! Finds service routes through global flags without hiding other commands.

use super::*;

fn args(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

#[test]
fn finds_channel_serve_after_global_options() {
    let cases: &[&[&str]] = &[
        &["--nats", "nats://localhost:4222"],
        &["--nats=nats://localhost:4222"],
        &["--colony=foo"],
        &["--colony", "foo"],
        &["--creds", "missing.creds", "--js-domain=hub"],
    ];
    for options in cases {
        let mut values = vec!["channel"];
        values.extend_from_slice(options);
        values.extend(["serve", "--help"]);
        let values = args(&values);
        let (command, rest) = leading(values.iter());
        assert_eq!(command, Some("channel"));
        assert_eq!(nested(rest), Some("serve"), "{values:?}");
    }
}

#[test]
fn leaves_other_nested_commands_and_unknown_options_visible() {
    for (values, expected) in [
        (args(&["list", "--help"]), Some("list")),
        (args(&["--unknown", "serve"]), Some("--unknown")),
        (args(&["--nats", "nats://localhost:4222"]), None),
    ] {
        assert_eq!(nested(values.iter()), expected);
    }
}

#[test]
fn leading_skips_only_known_global_options() {
    let values = args(&["--nats", "nats://localhost:4222", "--colony=foo", "channel", "serve"]);
    let (command, rest) = leading(values.iter());
    assert_eq!(command, Some("channel"));
    assert_eq!(rest.map(String::as_str).collect::<Vec<_>>(), ["serve"]);
    let values = args(&["--unknown", "channel"]);
    assert_eq!(leading(values.iter()).0, Some("--unknown"));
}
