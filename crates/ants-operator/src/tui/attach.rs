//! Native chat attach adapter.
use crate::messages::attachments::{self};
use crate::people::sealed::Keyring;
use ants_client::attachments::Listed;
use ants_proto::Uuid;
pub use ants_tui::attach::available;
#[cfg(not(windows))]
use anyhow::bail;
use anyhow::{Context as _, Result};
use async_nats::jetstream;
use std::path::{Path, PathBuf};

pub async fn open(js: &jetstream::Context, keyring: Option<&Keyring>, listed: &Listed) -> Result<String> {
    let path = fetched(js, keyring, listed).await?;
    let viewer = view(path).await?;
    Ok(format!("opened {} ({}) with {viewer}", listed.attachment.name, ants_client::attachments::size(listed.size())))
}

/// Open the file or URL at `path` with the system's viewer ([`opener`]): the viewer's name.
#[cfg(not(windows))]
pub(crate) async fn view(path: PathBuf) -> Result<&'static str> {
    let opener = opener();
    let status = tokio::process::Command::new(opener)
        .arg(&path)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .await
        .with_context(|| format!("running {opener} to open {}", path.display()))?;
    if !status.success() {
        bail!("{opener} {status} opening {}", path.display());
    }
    Ok(opener)
}

/// Open the file or URL at `path` with the app Windows associates with its type, as Explorer does: the viewer's name.
#[cfg(windows)]
pub(crate) async fn view(path: PathBuf) -> Result<&'static str> {
    tokio::task::spawn_blocking(move || shell_open(&path)).await.context("opening the file")??;
    Ok("its default app")
}

#[cfg(windows)]
fn shell_open(path: &Path) -> Result<()> {
    use std::os::windows::ffi::OsStrExt as _;
    use windows_sys::Win32::System::Com::{
        COINIT_APARTMENTTHREADED, COINIT_DISABLE_OLE1DDE, CoInitializeEx, CoUninitialize,
    };
    use windows_sys::Win32::UI::Shell::ShellExecuteW;
    use windows_sys::Win32::UI::WindowsAndMessaging::SW_SHOWNORMAL;

    let file: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
    // Shell extensions a file type's handler may use need COM on the calling thread.
    // SAFETY: the reserved pointer is null as required; a success is balanced by CoUninitialize below.
    let com =
        unsafe { CoInitializeEx(std::ptr::null(), (COINIT_APARTMENTTHREADED | COINIT_DISABLE_OLE1DDE) as u32) } >= 0;
    // SAFETY: `file` is NUL-terminated and outlives the call; the other pointers are null, which the call allows (the
    // default verb, no parameters, the current directory, no owner window).
    let done = unsafe {
        ShellExecuteW(
            std::ptr::null_mut(),
            std::ptr::null(),
            file.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            SW_SHOWNORMAL,
        )
    };
    let error = std::io::Error::last_os_error();
    if com {
        // SAFETY: balances the successful CoInitializeEx above, on the same thread.
        unsafe { CoUninitialize() };
    }
    // ShellExecuteW returns a value above 32 on success.
    if done as isize <= 32 {
        return Err(error).with_context(|| format!("opening {}", path.display()));
    }
    Ok(())
}

/// Fetch the attachment `listed`, checking its bytes and opening one sealed with `keyring` ([`attachments::open`]),
/// into a new private directory under the system's temporary one: the path of the file written.
pub async fn fetched(js: &jetstream::Context, keyring: Option<&Keyring>, listed: &Listed) -> Result<PathBuf> {
    let listed = available(listed)?;
    let (attachment, bytes) =
        attachments::open(js, keyring, &listed.handle, Some(&listed.attachment), listed.stored).await?;
    let dir = private_dir(&std::env::temp_dir(), attachment.id)?;
    let path = dir.join(&attachment.name);
    crate::files::write_new(&path, &bytes)?;
    Ok(path)
}

/// A new directory under `under` for attachment `id`, created rather than reused so that no path made beforehand (a
/// link) is written through.
fn private_dir(under: &Path, id: Uuid) -> Result<PathBuf> {
    let dir = under.join(format!("ants-attachment-{id}-{}", Uuid::now_v7().simple()));
    #[cfg_attr(not(unix), expect(unused_mut, reason = "only Unix sets a mode"))]
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(&dir).with_context(|| format!("creating {}", dir.display()))?;
    Ok(dir)
}

/// The system's viewer of a file: `open` on macOS, `wslview` under WSL, else `xdg-open`.
#[cfg(not(windows))]
fn opener() -> &'static str {
    let wsl = || {
        std::env::var_os("WSL_DISTRO_NAME").is_some()
            || std::fs::read_to_string("/proc/sys/kernel/osrelease")
                .is_ok_and(|release| release.to_ascii_lowercase().contains("microsoft"))
    };
    opener_on(std::env::consts::OS, wsl)
}

#[cfg(not(windows))]
fn opener_on(os: &str, wsl: impl FnOnce() -> bool) -> &'static str {
    match os {
        "macos" => "open",
        "linux" if wsl() => "wslview",
        _ => "xdg-open",
    }
}

/// Save the attachment `listed` as `ants attachment get -o` does: to `out`, in it when a directory, else to its name in
/// the current directory, one sealed opened with `keyring`. Returns the line telling so.
pub async fn save(
    js: &jetstream::Context,
    keyring: Option<&Keyring>,
    listed: &Listed,
    out: Option<&Path>,
) -> Result<String> {
    let listed = available(listed)?;
    let expected = Some(&listed.attachment);
    let (attachment, size, path) = attachments::save(js, keyring, &listed.handle, expected, listed.stored, out).await?;
    Ok(format!(
        "saved {} ({}, {}) to {}",
        attachment.name,
        ants_client::attachments::size(size),
        attachment.mime,
        path.display()
    ))
}

#[cfg(test)]
mod tests;
