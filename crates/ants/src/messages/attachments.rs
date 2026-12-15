//! Files attached to messages, from the CLI: reading those `--attach` names ([`Attach`]), storing them before the
//! message carrying them ([`store`]), listing them under a message ([`Listed`]) and saving one ([`save`], `ants
//! attachment get`), opening one sealed on a message between two humans ([`crate::people::sealed`]). The ants TUI attaches,
//! lists and saves through the same functions.

use std::io::Read as _;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

use ants_client::attachments::sizes;
use ants_client::attachments::{Listed, size};
use ants_daemon::files;
use ants_daemon::stream::reading::{self, Reading};
use ants_proto::{
    Attachment, AttachmentHandle, AttachmentScope, Envelope, MAX_ATTACHMENT_SIZE, MAX_ATTACHMENTS, SealedAttachment,
    Uuid, chan_reader, guess_mime, inbox_consumer, notes_consumer,
};
use anyhow::{Context as _, Result, bail, ensure};
use async_nats::jetstream;
use async_nats::jetstream::consumer::DeliverPolicy;
use chrono::{DateTime, Utc};
use serde::Deserialize;

use crate::people::humans::Me;
use crate::people::sealed;

/// The `--attach` of `ants ask`, `ants post` and `ants notes`.
#[derive(clap::Args, Debug, Default, Clone)]
pub struct Attach {
    /// Attach the file at PATH (repeat for up to 8, each at most 8 MiB), named by its base name, its media type
    /// guessed from its extension. The files are stored before the message, and nothing is sent when one fails.
    #[arg(long = "attach", value_name = "PATH")]
    pub paths: Vec<PathBuf>,
}

impl Attach {
    /// Read the files to attach ([`read_all`]).
    pub fn read(&self) -> Result<Vec<File>> {
        read_all(&self.paths)
    }
}

/// A file to attach: its reference, its id derived from it ([`files::attachment_id`]), and its bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct File {
    pub attachment: Attachment,
    pub bytes: Vec<u8>,
}

/// Read the files at `paths` to attach to one message: at most [`MAX_ATTACHMENTS`], each read with [`read`], each with
/// an id of its own ([`files::distinct`]).
pub fn read_all(paths: &[PathBuf]) -> Result<Vec<File>> {
    ensure!(
        paths.len() <= MAX_ATTACHMENTS,
        "{} files to attach: a message carries at most {MAX_ATTACHMENTS}",
        paths.len()
    );
    let mut files: Vec<File> = paths.iter().map(|path| read(path)).collect::<Result<_>>()?;
    files::distinct(files.iter_mut().map(|f| &mut f.attachment));
    Ok(files)
}

/// Read the file at `path` to attach: a regular file of at most [`MAX_ATTACHMENT_SIZE`] bytes, named by its base name,
/// of the media type its extension gives ([`guess_mime`]).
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
        let (len, max) = sizes(len, MAX_ATTACHMENT_SIZE);
        format!("{shown} is {len}: an attachment is at most {max}")
    };
    ensure!(meta.len() <= MAX_ATTACHMENT_SIZE, too_big(meta.len()));
    let mut bytes = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or_default());
    file.take(MAX_ATTACHMENT_SIZE + 1).read_to_end(&mut bytes).with_context(|| format!("reading {shown}"))?;
    ensure!(bytes.len() as u64 <= MAX_ATTACHMENT_SIZE, too_big(bytes.len() as u64));
    let attachment = files::reference(name, guess_mime(name), &bytes).with_context(|| format!("attaching {shown}"))?;
    Ok(File { attachment, bytes })
}

/// `text` to attach as the file `name`, of at most [`MAX_ATTACHMENT_SIZE`] bytes, of the media type its name gives.
pub fn text(name: &str, text: &str) -> Result<File> {
    let len = text.len() as u64;
    let (shown, max) = sizes(len, MAX_ATTACHMENT_SIZE);
    ensure!(len <= MAX_ATTACHMENT_SIZE, "{name} would be {shown}: an attachment is at most {max}");
    let bytes = text.as_bytes().to_vec();
    let attachment = files::reference(name, guess_mime(name), &bytes).with_context(|| format!("attaching {name}"))?;
    Ok(File { attachment, bytes })
}

/// The references of `files`, as the message carrying them holds them.
pub fn references(files: &[File]) -> Vec<Attachment> {
    files.iter().map(|file| file.attachment.clone()).collect()
}

/// Store `files` under the handles `handle_of` gives their ids, those of the message about to carry them, before it is
/// sent.
pub async fn store(
    js: &jetstream::Context,
    files: &[File],
    handle_of: impl Fn(Uuid) -> AttachmentHandle,
) -> Result<()> {
    for file in files {
        files::put(js, &handle_of(file.attachment.id), &file.attachment, &file.bytes).await?;
    }
    Ok(())
}

/// The lines of `listed` under a message, each at `indent` and ending in a newline.
pub fn render(listed: &[Listed], indent: &str) -> String {
    listed.iter().map(|l| format!("{indent}{}\n", l.line())).collect()
}

/// Read the attachment under `handle` and check its bytes against `expected`, the reference of the message carrying
/// it, or without one against the reference stored with them; missing chunks are waited for as [`files::get_stored`]
/// does for a message the hub stored at `stored`.
pub async fn fetch(
    js: &jetstream::Context,
    handle: &AttachmentHandle,
    expected: Option<&Attachment>,
    stored: Option<DateTime<Utc>>,
) -> Result<(Attachment, Vec<u8>)> {
    files::get_stored(js, handle, expected, stored).await
}

/// Where an attachment named `name` is saved: `out`, or in it under `name` when it is a directory; `./name` without.
pub fn target(out: Option<&Path>, name: &str) -> PathBuf {
    match out {
        Some(dir) if dir.is_dir() => dir.join(name),
        Some(path) => path.to_owned(),
        None => PathBuf::from(name),
    }
}

/// Read the attachment under `handle` and check its bytes ([`fetch`]) against `expected`, the reference of the message
/// carrying it, if given, which the hub stored at `stored`. When the store holds it as an attachment of a sealed message
/// ([`SealedAttachment::STORED_NAME`]), or `expected` is sealed, its reference and content key are those of the sealed
/// message carrying it, which `keyring` opens ([`sealed::carrier`]), and its bytes are opened; refused when that
/// message does not open on this device. Returns its reference and bytes.
pub async fn open(
    js: &jetstream::Context,
    keyring: Option<&sealed::Keyring>,
    handle: &AttachmentHandle,
    expected: Option<&Attachment>,
    carried: Option<DateTime<Utc>>,
) -> Result<(Attachment, Vec<u8>)> {
    let sealed_expected = expected.is_some_and(|e| e.sealed.is_some());
    let (stored, bytes) = fetch(js, handle, expected.filter(|_| !sealed_expected), carried).await?;
    let stored_sealed = stored.name == SealedAttachment::STORED_NAME
        && stored.mime == Attachment::UNKNOWN_MIME
        && matches!(handle.scope, AttachmentScope::Inbox(_));
    if !stored_sealed && !sealed_expected {
        return Ok((stored, bytes));
    }
    match Box::pin(sealed::carrier(js, keyring, handle)).await? {
        sealed::Carrier::Opened(key, reference) => {
            let bytes = if reference.sealed.is_some() {
                sealed::open_attachment(&key, &reference, &bytes)?
            } else {
                ensure!(
                    bytes.len() as u64 == reference.size && files::sha256(&bytes) == reference.sha256,
                    "attachment {handle} does not match its reference: it changed or is incomplete"
                );
                bytes
            };
            Ok((reference, bytes))
        }
        sealed::Carrier::Unopened(state) => bail!(
            "attachment {handle} is sealed with a message this device does not open ({}): {}",
            state.placeholder(),
            match state {
                ants_client::sealed::State::Forged => "it is forged",
                _ => "sent before this device had an encryption key, or not sealed for it",
            }
        ),
        sealed::Carrier::None if sealed_expected => bail!("attachment {handle} is on no sealed message stored"),
        sealed::Carrier::None => Ok((stored, bytes)),
    }
}

/// Save the attachment under `handle` where [`target`] puts it, read and opened as [`open`] does with `keyring`,
/// `expected` and `stored`: nothing is written when its bytes do not match. Returns its reference, the size of the file and the path
/// written.
pub async fn save(
    js: &jetstream::Context,
    keyring: Option<&sealed::Keyring>,
    handle: &AttachmentHandle,
    expected: Option<&Attachment>,
    stored: Option<DateTime<Utc>>,
    out: Option<&Path>,
) -> Result<(Attachment, u64, PathBuf)> {
    if let Some(path) = out.filter(|path| !path.is_dir())
        && path.exists()
    {
        bail!("{} exists: not overwriting it (-o names another path)", path.display());
    }
    let (attachment, bytes) = open(js, keyring, handle, expected, stored).await?;
    let path = target(out, &attachment.name);
    crate::files::write_new(&path, &bytes)?;
    Ok((attachment, bytes.len() as u64, path))
}

/// `ants attachment get HANDLE [-o PATH]`.
pub async fn get(nats: &crate::connection::Nats<'_>, handle: &AttachmentHandle, out: Option<&Path>) -> Result<()> {
    let (_, js) = nats.connect("ants-cli").await?;
    let keyring = if nats.me.role.is_human() { sealed::Keyring::load(nats, &js).await } else { None };
    let (attachment, bytes, path) = save_handle(&js, &nats.me, keyring.as_ref(), handle, out).await?;
    println!("saved {} ({}, {}) to {}", attachment.name, size(bytes), attachment.mime, path.display());
    Ok(())
}

/// [`save`] of the attachment under `handle`, with no message at hand. Missing chunks of one made over
/// [`files::RECENT`] ago are waited for when the message carrying it, read back with `me`'s credentials, was stored
/// within that time ([`carried_recently`]), as one from a leaf's outbox after a long outage.
async fn save_handle(
    js: &jetstream::Context,
    me: &Me,
    keyring: Option<&sealed::Keyring>,
    handle: &AttachmentHandle,
    out: Option<&Path>,
) -> Result<(Attachment, u64, PathBuf)> {
    match save(js, keyring, handle, None, None, out).await {
        Err(e) if files::missing(&e) && !files::recent(handle, None, Utc::now()) => {
            let Some(reader) = carrier_reader(me, handle) else { return Err(e) };
            match carried_recently(js, &reader, me.reading(), keyring, handle).await? {
                Some(stored) => save(js, keyring, handle, None, Some(stored), out).await,
                None => Err(e),
            }
        }
        saved => saved,
    }
}

/// The reader through which `me` reads back the messages on the subject of the message carrying the attachment under
/// `handle` ([`Me::reading`]): none to name for a human or an assistant, who read by message gets; for an ant, a spare of its inbox
/// consumer, its notes reader or its channel reader, whose pinned filters cover that subject. None for an inbox message
/// an ant sent to another, which only its daemon reads back ([`ants_proto::sent_reader`]).
fn carrier_reader(me: &Me, handle: &AttachmentHandle) -> Option<String> {
    if me.reading() == Reading::Gets {
        return Some(String::new());
    }
    match &handle.scope {
        AttachmentScope::Inbox(to) => (to == &me.id).then(|| inbox_consumer(&me.id)),
        AttachmentScope::Notes(_) => Some(notes_consumer(&me.id)),
        AttachmentScope::Chan(_) => Some(chan_reader(&me.id)),
    }
}

/// When the hub stored the message carrying the attachment under `handle`, if within [`files::RECENT`]: looked for
/// among the messages stored on its message's subject since, read back as `reading` says through `reader`
/// ([`carrier_reader`]), a sealed one opened with `keyring`.
async fn carried_recently(
    js: &jetstream::Context,
    reader: &str,
    reading: Reading,
    keyring: Option<&sealed::Keyring>,
    handle: &AttachmentHandle,
) -> Result<Option<DateTime<Utc>>> {
    #[derive(Deserialize)]
    struct Carried {
        id: Uuid,
    }
    #[derive(Deserialize)]
    struct Carrying {
        #[serde(default)]
        attachments: Vec<Carried>,
    }
    let carries = |payload: &[u8]| {
        if let Ok(envelope) = serde_json::from_slice::<Envelope>(payload)
            && envelope.sealed.is_some()
        {
            return match keyring.and_then(|k| k.open(&envelope)) {
                Some(sealed::Opening::Opened(body)) => body.attachments.iter().any(|a| a.id == handle.id),
                _ => false,
            };
        }
        serde_json::from_slice::<Carrying>(payload).is_ok_and(|m| m.attachments.iter().any(|a| a.id == handle.id))
    };
    let since = std::time::SystemTime::now() - files::RECENT;
    let start = DeliverPolicy::ByStartTime { start_time: since.into() };
    let mut found = None;
    reading::read_back(js, reader, reading, &handle.message_subject(), start, |_, stored, _, payload| {
        if !carries(payload) {
            return ControlFlow::Continue(());
        }
        found = Some(stored.into());
        ControlFlow::Break(())
    })
    .await
    .with_context(|| format!("reading the messages that may carry attachment {handle}"))?;
    Ok(found)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ants_proto::{FILES_STREAM, NotesPost, Permissions, Role, UserId};
    use futures::StreamExt as _;

    use super::*;
    use crate::test_support::Server;

    async fn save_after_retry(
        server: &Server,
        writer: &jetstream::Context,
        reader: &jetstream::Context,
        me: &Me,
        handle: &AttachmentHandle,
        attachment: &Attachment,
        out: &Path,
    ) -> Result<(Attachment, u64, PathBuf)> {
        let subject = format!("$JS.API.DIRECT.GET.{FILES_STREAM}.{}", handle.chunk_subject(0));
        let observer = "observer".parse().unwrap();
        let creds = server.dir().join("attachment-observer.creds");
        let rights = Permissions { publish: vec![subject.clone()], subscribe: vec![subject.clone()] };
        crate::test_support::issue_with(&server.dir().join("auth"), &observer, Role::Human.into(), rights, &creds)?;
        let (saved, ()) = tokio::time::timeout(Duration::from_secs(30), async {
            let options = async_nats::ConnectOptions::with_credentials_file(&creds).await?;
            let client = options.connect(&server.url).await?;
            let mut gets = ants_daemon::bus::relayed::subscribe(&client, subject.clone()).await?;
            // Round-trip on this connection before starting a reader on a different connection.
            client.publish(subject, "ready".into()).await?;
            let ready = gets.next().await.context("attachment get subscription closed")?;
            assert_eq!(ready.payload, "ready");

            tokio::try_join!(save_handle(reader, me, None, handle, Some(out)), async {
                // The first get misses before the carrier lookup. The second misses after it. The third
                // proves that the reader is retrying the missing chunk before it has been published.
                for _ in 0..3 {
                    gets.next().await.context("attachment get subscription closed")?;
                }
                files::put(writer, handle, attachment, b"kept").await?;
                Ok(())
            })
        })
        .await
        .with_context(|| format!("timed out observing the missing chunk retry and saving {handle}"))??;
        Ok(saved)
    }

    #[test]
    fn media_types_come_from_the_extension() {
        assert_eq!(guess_mime("Shot.PNG"), "image/png");
        assert_eq!(guess_mime("photo.jpeg"), "image/jpeg");
        assert_eq!(guess_mime("build.log"), "text/plain");
        assert_eq!(guess_mime("archive.tar.gz"), "application/gzip");
        for unknown in ["Makefile", "data.bin", "trailing."] {
            assert_eq!(guess_mime(unknown), Attachment::UNKNOWN_MIME, "{unknown}");
        }
        assert_eq!(
            [0, 1023, 1024, 1536, 240 * 1024, 8 * 1024 * 1024].map(size),
            ["0 B", "1023 B", "1.0 KiB", "1.5 KiB", "240 KiB", "8.0 MiB"]
        );
    }

    #[test]
    fn only_files_within_the_limits_are_attached() {
        let dir = ants_test_support::scratch_dir("attach");
        let shot = dir.join("shot.png");
        std::fs::write(&shot, b"\x89PNG").unwrap();
        let read = read(&shot).unwrap();
        assert_eq!((read.attachment.name.as_str(), read.attachment.mime.as_str()), ("shot.png", "image/png"));
        assert_eq!((read.attachment.size, read.bytes.as_slice()), (4, b"\x89PNG".as_slice()));
        assert_eq!(read.attachment.sha256, files::sha256(b"\x89PNG"));

        let big = dir.join("big.bin");
        std::fs::File::create(&big).unwrap().set_len(MAX_ATTACHMENT_SIZE + 1).unwrap();
        let refused = super::read(&big).unwrap_err().to_string();
        assert!(refused.contains("is 8388609 bytes: an attachment is at most 8388608 bytes"), "{refused}");
        std::fs::File::create(&big).unwrap().set_len(MAX_ATTACHMENT_SIZE * 2).unwrap();
        let refused = super::read(&big).unwrap_err().to_string();
        assert!(refused.contains("is 16 MiB: an attachment is at most 8.0 MiB"), "{refused}");
        std::fs::File::create(&big).unwrap().set_len(MAX_ATTACHMENT_SIZE).unwrap();
        assert_eq!(super::read(&big).unwrap().attachment.size, MAX_ATTACHMENT_SIZE);

        assert!(super::read(&dir).unwrap_err().to_string().contains("is no file"));
        #[cfg(unix)]
        {
            let fifo = dir.join("pipe");
            let made = std::process::Command::new("mkfifo").arg(&fifo).status().unwrap();
            assert!(made.success());
            let refused = super::read(&fifo).unwrap_err().to_string();
            assert!(refused.contains("is no file: only a file is attached"), "{refused}");
        }
        assert!(super::read(&dir.join("missing")).is_err());
        assert_eq!(read_all(&vec![shot.clone(); MAX_ATTACHMENTS]).unwrap().len(), MAX_ATTACHMENTS);
        let many = read_all(&vec![shot; MAX_ATTACHMENTS + 1]).unwrap_err().to_string();
        assert!(many.contains("9 files to attach: a message carries at most 8"), "{many}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn an_attachment_is_saved_once_and_only_as_stored() {
        let Some(server) = Server::start() else { return };
        let (alice, dev_a): (UserId, UserId) = ("alice".parse().unwrap(), "dev-a".parse().unwrap());
        let (_, js) = server.connect_as(&alice, Role::Human).await;
        js.create_stream(ants_daemon::hub::files_config()).await.unwrap();
        let dir = server.dir().join("saved");
        std::fs::create_dir_all(&dir).unwrap();
        let source = dir.join("report.txt");
        std::fs::write(&source, b"findings").unwrap();

        let attached = read_all(std::slice::from_ref(&source)).unwrap();
        let mut message = Envelope::new(alice.clone(), dev_a, "see attached");
        message.attachments = references(&attached);
        store(&js, &attached, |id| message.attachment_handle(id)).await.unwrap();
        let [shown] = ants_client::attachments::listed_on(&message.subject(), &message.attachments).try_into().unwrap();
        assert_eq!(shown.handle, message.attachment_handle(attached[0].attachment.id));

        let out = dir.join("out");
        std::fs::create_dir(&out).unwrap();
        let (saved, _, path) = save(&js, None, &shown.handle, Some(&shown.attachment), None, Some(&out)).await.unwrap();
        assert_eq!((saved, path.clone()), (attached[0].attachment.clone(), out.join("report.txt")));
        assert_eq!(std::fs::read(&path).unwrap(), b"findings");
        let again = save(&js, None, &shown.handle, None, None, Some(&out)).await.unwrap_err().to_string();
        assert!(again.contains("exists: not overwriting it"), "{again}");
        assert_eq!(std::fs::read(&path).unwrap(), b"findings");

        let named = out.join("renamed.txt");
        let lying = Attachment { sha256: files::sha256(b"other"), ..shown.attachment.clone() };
        let mismatch = save(&js, None, &shown.handle, Some(&lying), None, Some(&named)).await.unwrap_err().to_string();
        assert!(mismatch.contains("does not match its reference"), "{mismatch}");
        assert!(!named.exists(), "nothing written when the bytes do not match");
        save(&js, None, &shown.handle, None, None, Some(&named)).await.unwrap();
        assert_eq!(std::fs::read(&named).unwrap(), b"findings");

        let unknown = message.attachment_handle(Uuid::now_v7());
        assert!(
            save(&js, None, &unknown, None, None, Some(&out)).await.unwrap_err().to_string().contains("is not stored")
        );
    }

    #[tokio::test]
    async fn an_old_attachment_on_a_message_stored_just_now_is_waited_for() {
        let Some(server) = Server::start() else { return };
        let (alice, dev_a): (UserId, UserId) = ("alice".parse().unwrap(), "dev-a".parse().unwrap());
        let (_, js) = server.connect_as(&alice, Role::Human).await;
        js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
        js.create_stream(ants_daemon::hub::files_config()).await.unwrap();
        let out = server.dir().join("got");
        std::fs::create_dir_all(&out).unwrap();
        // UUIDv7 ids made in November 2023.
        let old = |n: u8| -> Uuid { format!("018bcfe5-6800-7000-8000-0000000000{n:02x}").parse().unwrap() };

        // Kept in a leaf's outbox through a long outage: its message is stored now, its chunks later.
        let kept = Attachment { id: old(0), ..files::reference("kept.txt", "text/plain", b"kept").unwrap() };
        let mut message = Envelope::new(alice.clone(), dev_a, "see attached");
        message.attachments = vec![kept.clone()];
        ants_daemon::bus::store(&js, message.subject(), &message, &message.id.to_string()).await.unwrap();
        let handle = message.attachment_handle(kept.id);
        let me = Me { id: alice, role: Role::Human, assistant_of: None };
        let (saved, _, path) = save_after_retry(&server, &js, &js, &me, &handle, &kept, &out).await.unwrap();
        assert_eq!((saved, std::fs::read(path).unwrap()), (kept, b"kept".to_vec()));

        // One no recent message carries is not waited for.
        let started = std::time::Instant::now();
        let gone = save_handle(&js, &me, None, &message.attachment_handle(old(1)), Some(&out)).await.unwrap_err();
        assert!(files::missing(&gone), "{gone:#}");
        assert!(started.elapsed() < files::SETTLE / 2, "not waited for");
    }

    #[tokio::test]
    async fn an_ant_waits_for_an_old_attachment_on_a_message_it_reads_stored_just_now() {
        let Some(server) = Server::start() else { return };
        let (alice, dev_a, dev_b): (UserId, UserId, UserId) =
            ("alice".parse().unwrap(), "dev-a".parse().unwrap(), "dev-b".parse().unwrap());
        let (_, js) = server.connect_as(&alice, Role::Human).await;
        js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
        js.create_stream(ants_daemon::hub::files_config()).await.unwrap();
        let (_, ant_js) = server.connect_as(&dev_a, Role::Ant).await;
        let me = Me { id: dev_a.clone(), role: Role::Ant, assistant_of: None };
        let out = server.dir().join("got");
        std::fs::create_dir_all(&out).unwrap();
        // UUIDv7 ids made in November 2023.
        let old = |n: u8| -> Uuid { format!("018bcfe5-6800-7000-8000-0000000000{n:02x}").parse().unwrap() };
        let kept =
            |n: u8| Attachment { id: old(n), ..files::reference(&format!("{n}.txt"), "text/plain", b"kept").unwrap() };

        // Each kept in a leaf's outbox through a long outage: the message is stored now, its chunks later. The ant reads
        // them through spares of its inbox consumer and its notes reader.
        let mut message = Envelope::new(alice.clone(), dev_a.clone(), "see attached");
        message.attachments = vec![kept(0)];
        ants_daemon::bus::store(&js, message.subject(), &message, &message.id.to_string()).await.unwrap();
        let mut post = NotesPost::new(message.thread_id.clone(), alice.clone(), "notes attached");
        post.attachments = vec![kept(1)];
        ants_daemon::bus::store(&js, post.subject(), &post, &post.id.to_string()).await.unwrap();
        for (handle, attachment) in
            [(message.attachment_handle(old(0)), kept(0)), (post.attachment_handle(old(1)), kept(1))]
        {
            let (saved, _, path) =
                save_after_retry(&server, &js, &ant_js, &me, &handle, &attachment, &out).await.unwrap();
            assert_eq!((saved, std::fs::read(path).unwrap()), (attachment, b"kept".to_vec()));
        }

        // Nor one no recent message carries, nor one of a message it sent, which only its daemon reads back.
        let mut sent = Envelope::new(dev_a.clone(), dev_b, "sent attached");
        sent.attachments = vec![kept(2)];
        ants_daemon::bus::store(&ant_js, sent.subject(), &sent, &sent.id.to_string()).await.unwrap();
        for handle in [message.attachment_handle(old(3)), sent.attachment_handle(old(2))] {
            let started = std::time::Instant::now();
            let gone = save_handle(&ant_js, &me, None, &handle, Some(&out)).await.unwrap_err();
            assert!(files::missing(&gone), "{gone:#}");
            assert!(started.elapsed() < files::SETTLE / 2, "not waited for");
        }
    }
}
