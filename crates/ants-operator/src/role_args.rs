//! Finds the command and nested subcommand without consuming global operator options.

/// The command after global options, with the remaining arguments left intact.
pub fn leading<'a>(args: impl IntoIterator<Item = &'a String>) -> (Option<&'a str>, impl Iterator<Item = &'a String>) {
    let mut options = args.into_iter();
    let command = nested(&mut options);
    (command, options)
}

pub(crate) fn nested<'a>(mut options: impl Iterator<Item = &'a String>) -> Option<&'a str> {
    loop {
        match options.next().map(String::as_str) {
            Some("--nats" | "--creds" | "--js-domain" | "--colony") => {
                options.next();
            }
            Some(value)
                if ["--nats=", "--creds=", "--js-domain=", "--colony="].iter().any(|flag| value.starts_with(flag)) => {}
            value => break value,
        }
    }
}

#[cfg(test)]
mod tests;
