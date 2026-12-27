//! Shared attachment files.
pub use ants_client::attachments::{attachment_id, distinct, sha256};
use ants_proto::{Attachment, MAX_ATTACHMENT_SIZE, guess_mime};
use anyhow::{Context as _, Result, ensure};
use std::{io::Read as _, path::Path};
/// A file to attach: its reference, its id derived from it ([`crate::attachments::attachment_id`]), and its bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct File {
    pub attachment: Attachment,
    pub bytes: Vec<u8>,
}

pub fn text(name: &str, text: &str) -> Result<File> {
    let len = text.len() as u64;
    let (shown, max) = ants_client::attachments::sizes(len, MAX_ATTACHMENT_SIZE);
    ensure!(len <= MAX_ATTACHMENT_SIZE, "{name} would be {shown}: an attachment is at most {max}");
    let bytes = text.as_bytes().to_vec();
    let attachment =
        crate::attachments::reference(name, guess_mime(name), &bytes).with_context(|| format!("attaching {name}"))?;
    Ok(File { attachment, bytes })
}

pub fn reference(name: &str, mime: &str, bytes: &[u8]) -> Result<Attachment> {
    let mut a = Attachment::new(name, mime, bytes.len() as u64, sha256(bytes))?;
    let now = u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or_default();
    let period = 3_600_000;
    a.id = attachment_id(&a, now - now % period, 0);
    Ok(a)
}

pub fn read(path: &Path) -> Result<File> {
    let shown = path.display();
    let name = path.file_name().with_context(|| format!("{shown} names no file to attach"))?;
    let name = name.to_str().with_context(|| format!("the name of {shown} is not UTF-8: rename it to attach it"))?;
    let no_file = || format!("{shown} is no file: only a file is attached");
    // Opening a FIFO would wait for a writer: what is no regular file is refused before it is opened.
    let meta = std::fs::metadata(path).with_context(|| format!("reading {shown}"))?;
    ensure!(meta.is_file(), no_file());
    let file = std::fs::File::open(path).with_context(|| format!("opening {shown} to attach it"))?;
    let meta = file.metadata().with_context(|| format!("reading {shown}"))?;
    ensure!(meta.is_file(), no_file());
    let too_big = |len| {
        let (len, max) = ants_client::attachments::sizes(len, MAX_ATTACHMENT_SIZE);
        format!("{shown} is {len}: an attachment is at most {max}")
    };
    ensure!(meta.len() <= MAX_ATTACHMENT_SIZE, too_big(meta.len()));
    let mut bytes = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or_default());
    file.take(MAX_ATTACHMENT_SIZE + 1).read_to_end(&mut bytes).with_context(|| format!("reading {shown}"))?;
    ensure!(bytes.len() as u64 <= MAX_ATTACHMENT_SIZE, too_big(bytes.len() as u64));
    let attachment =
        crate::attachments::reference(name, guess_mime(name), &bytes).with_context(|| format!("attaching {shown}"))?;
    Ok(File { attachment, bytes })
}
