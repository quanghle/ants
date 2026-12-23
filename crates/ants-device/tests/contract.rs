//! Standalone native selection and the cross-component Anthub sign-in contract.

use std::path::PathBuf;

#[path = "../examples/consumer/args.rs"]
mod consumer_args;

#[test]
fn a_missing_manual_file_is_not_a_managed_selection() {
    let path = PathBuf::from("/no/ants-device/selection.creds");
    assert_eq!(ants_device::select(ants_device::Source::File(path)), Err(ants_device::Error::Absent));
}

#[test]
fn conflicting_and_repeated_consumer_sources_never_fall_back() {
    use ants_device::{Error, Source};

    let args = |values: &[&str]| consumer_args::parse(values.iter().map(|v| (*v).to_owned()));
    let origin = ["--origin", "https://hub.example"];
    for sources in [
        vec!["--creds", "missing", "--config", "valid"],
        vec!["--config", "valid", "--creds", "missing"],
        vec!["--creds", "missing", "--creds", "valid"],
        vec!["--config", "valid", "--config", "another"],
        vec!["--colony", "work", "--colony", "work", "--config", "valid"],
        vec!["--colony", "work"],
        vec!["--creds", "missing", "--colony", "work"],
        vec!["--creds", ""],
        vec!["--config", ""],
        vec!["--creds", "manual", "--protocol", "1", "--protocol", "2"],
    ] {
        let values = [sources, origin.to_vec()].concat();
        assert_eq!(args(&values), Err(Error::Invalid), "{values:?}");
    }
    for sources in [vec!["--config", "valid", "--colony", "work"], vec!["--colony", "work", "--config", "valid"]] {
        let values = [sources, origin.to_vec()].concat();
        assert_eq!(
            args(&values),
            Ok((
                Source::Managed { config: PathBuf::from("valid"), colony: Some("work".to_owned()) },
                "https://hub.example".to_owned(),
                None
            ))
        );
    }
    assert_eq!(
        args(&["--creds", "manual", "--origin", "https://hub.example", "--protocol", "2"]),
        Ok((Source::File(PathBuf::from("manual")), "https://hub.example".to_owned(), Some(2)))
    );
    assert_eq!(args(&["--origin", "https://hub.example"]), Err(Error::Absent));
    assert_eq!(args(&["--creds", "manual"]), Err(Error::InvalidOrigin));
    assert_eq!(
        args(&["--creds", "manual", "--origin", "https://hub.example", "--origin", "https://another.example"]),
        Err(Error::Invalid)
    );
}
