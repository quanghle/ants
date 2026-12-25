//! Human-to-human sealing on the independent CLI's public HTTP routes.

use std::collections::{BTreeMap, BTreeSet};

use super::{Device, call, id, path, request, verified_device};
use crate::http::HttpApi;
use ants_client::sealed::{self, Opening, State};
use ants_proto::{Attachment, AttachmentHandle, AttachmentScope, DeviceId, DeviceKey, Envelope, UserId};
use anyhow::{Context, Result, bail};
use nkeys::XKey;

type Recipients = BTreeMap<DeviceId, DeviceKey>;

pub(super) async fn human(api: &HttpApi, base: &str, human: &UserId) -> Result<bool> {
    let found: Option<ants_proto::HumanEntry> = ants_client::api::http_json(
        api,
        request("GET", path(base, &format!("humans/{}", id(human.as_str()))), None::<()>, None)?,
    )
    .await?
    .map(serde_json::from_value)
    .transpose()?;
    if let Some(found) = found {
        anyhow::ensure!(found.human == *human, "human entry names another human");
        return Ok(true);
    }
    Ok(false)
}

async fn devices(api: &HttpApi, base: &str, human: &UserId) -> Result<Recipients> {
    let tail = format!("device-keys?human={}", id(human.as_str()));
    let mut cursor: Option<String> = None;
    let mut seen = BTreeSet::new();
    let mut found = BTreeMap::new();
    loop {
        let tail = if let Some(cursor) = &cursor { format!("{tail}&cursor={}", id(cursor)) } else { tail.clone() };
        let page: ants_proto::api::Page<ants_proto::api::DeviceEntry> =
            serde_json::from_value(call(api, request("GET", path(base, &tail), None::<()>, None)?).await?)?;
        for entry in page.items {
            if let Ok(Some((device, key))) = verified_device(base, human, &entry.jwt) {
                found.insert(device, key);
            }
        }
        let Some(next) = page.next_cursor.filter(|next| seen.insert(next.clone())) else { break };
        cursor = Some(next);
    }
    Ok(found)
}

pub(super) async fn keyed(api: &HttpApi, base: &str, human: &UserId) -> Result<bool> {
    Ok(!devices(api, base, human).await?.is_empty())
}

pub(super) async fn publish(api: &HttpApi, base: &str, device: &Device) -> Result<()> {
    let (own, _) =
        verified_device(base, &device.human, &device.jwt)?.context("the credentials bind no encryption key")?;
    let tail = format!("device-keys/{}/{}", id(device.human.as_str()), own);
    call(
        api,
        request(
            "PUT",
            path(base, &tail),
            Some(ants_proto::api::DeviceEntry { jwt: device.jwt.clone() }),
            Some(&uuid::Uuid::now_v7().to_string()),
        )?,
    )
    .await?;
    Ok(())
}

async fn assistant(api: &HttpApi, base: &str, human: &UserId) -> Result<Option<(UserId, DeviceId, DeviceKey)>> {
    let standing = standing(api, base, human).await?;
    if !standing.verified || standing.signer_revoked {
        return Ok(None);
    }
    Ok(standing.assistant.zip(standing.sealing).map(|(ant, key)| (ant, key.device, key.xkey)))
}

async fn standing(api: &HttpApi, base: &str, human: &UserId) -> Result<ants_proto::api::AssistantStanding> {
    let tail = format!("assistants/{}", id(human.as_str()));
    let standing: ants_proto::api::AssistantStanding =
        serde_json::from_value(call(api, request("GET", path(base, &tail), None::<()>, None)?).await?)?;
    anyhow::ensure!(standing.human == *human, "assistant standing names {}, not {human}", standing.human);
    Ok(standing)
}

pub(super) async fn parties(api: &HttpApi, base: &str, envelope: &Envelope) -> Result<Option<(UserId, UserId)>> {
    if envelope.sealed.is_none() || envelope.webhook || !human(api, base, &envelope.to).await? {
        return Ok(None);
    }
    if human(api, base, &envelope.from).await? {
        return Ok(Some((envelope.from.clone(), envelope.to.clone())));
    }
    if let Some(claim) = &envelope.on_behalf_of
        && human(api, base, claim).await?
    {
        let standing = standing(api, base, claim).await?;
        if standing.verified && !standing.signer_revoked && standing.assistant.as_ref() == Some(&envelope.from) {
            return Ok(Some((claim.clone(), envelope.to.clone())));
        }
    }
    Ok(None)
}

async fn recipients(api: &HttpApi, base: &str, device: &Device, to: &UserId) -> Result<(DeviceId, XKey, Recipients)> {
    let (own, xkey) = device.encryption()?;
    let own_key: DeviceKey = xkey.public_key().parse()?;
    let mut mine = devices(api, base, &device.human).await?;
    let mut theirs = devices(api, base, to).await?;
    if theirs.is_empty() {
        bail!(
            "{to} has no device whose encryption key is verified, so nothing is sealed; `--plaintext` sends it in the clear"
        );
    }
    match mine.get(&own) {
        Some(key) if *key != own_key => {
            bail!("the encryption key of this device ({own}) is not verified; `ants renew` binds the verified key")
        }
        Some(_) => {}
        None => {
            publish(api, base, device).await?;
            mine.insert(own, own_key);
        }
    }
    if let Some((_, device, key)) = assistant(api, base, &device.human).await? {
        mine.insert(device, key);
    }
    if let Some((_, device, key)) = assistant(api, base, to).await? {
        theirs.insert(device, key);
    }
    mine.extend(theirs);
    Ok((own, xkey, mine))
}

pub(super) async fn prepare(
    api: &HttpApi,
    base: &str,
    device: &Device,
    envelope: &mut Envelope,
    attachments: &mut [(Attachment, Vec<u8>)],
) -> Result<()> {
    let (own, xkey, mine) = recipients(api, base, device, &envelope.to).await?;
    let recipients: Vec<_> = mine.iter().map(|(device, key)| (*device, key)).collect();
    let key = sealed::content_key();
    let mut references = std::mem::take(&mut envelope.attachments);
    for (reference, bytes) in attachments.iter_mut() {
        let (private, stored, ciphertext) =
            sealed::seal_attachment(&key, reference, bytes).map_err(anyhow::Error::msg)?;
        *reference = stored;
        *bytes = ciphertext;
        references.push(private);
    }
    sealed::seal_envelope(envelope, &key, references, own, &xkey, &recipients).map_err(anyhow::Error::msg)
}

pub(super) async fn title(
    api: &HttpApi,
    base: &str,
    device: &Device,
    title: &mut ants_proto::ThreadTitle,
    to: &UserId,
) -> Result<()> {
    let (own, xkey, recipients) = recipients(api, base, device, to).await?;
    let recipients: Vec<_> = recipients.iter().map(|(device, key)| (*device, key)).collect();
    sealed::seal_title(title, own, &xkey, &recipients).map_err(anyhow::Error::msg)
}

async fn sender(
    api: &HttpApi,
    base: &str,
    from: &UserId,
    id: &DeviceId,
    owners: &[Option<&UserId>],
) -> Result<Option<DeviceKey>> {
    let keys = devices(api, base, from).await?;
    if let Some(key) = keys.get(id) {
        return Ok(Some(key.clone()));
    }
    // The sending device of an assistant is named as that ant, not as its human.
    for owner in std::iter::once(Some(from)).chain(owners.iter().copied()).flatten().collect::<BTreeSet<_>>() {
        if let Some((ant, device, key)) = assistant(api, base, owner).await?
            && ant == *from
            && device == *id
        {
            return Ok(Some(key));
        }
    }
    Ok(None)
}

pub(super) async fn open(
    api: &HttpApi,
    base: &str,
    device: &Device,
    envelope: &Envelope,
) -> Result<Opening<(sealed::ContentKey, ants_proto::SealedBody)>> {
    let Some(sealed) = &envelope.sealed else { return Ok(Opening::Unreadable) };
    let (own, xkey) = match device.encryption() {
        Ok(key) => key,
        Err(error) => {
            eprintln!("not opening sealed messages: {error:#}");
            return Ok(Opening::Unreadable);
        }
    };
    if sealed.key_for(&own).is_none() {
        return Ok(Opening::Unreadable);
    }
    let sender =
        sender(api, base, &envelope.from, &sealed.device, &[Some(&envelope.to), envelope.on_behalf_of.as_ref()])
            .await?;
    Ok(sealed::open_message(envelope, &own, &xkey, sender.as_ref()))
}

pub(super) fn state_text(state: State) -> &'static str {
    state.placeholder()
}

pub(super) async fn read(api: &HttpApi, base: &str, device: &Device, value: &mut serde_json::Value) -> Result<()> {
    if let Some(items) = value.get_mut("items").and_then(serde_json::Value::as_array_mut) {
        for item in items {
            Box::pin(read(api, base, device, item)).await?;
        }
    }
    if let Some(title) = value.get_mut("title").filter(|title| title.get("sealed").is_some()) {
        Box::pin(read(api, base, device, title)).await?;
    }
    if value.get("sealed").is_some_and(serde_json::Value::is_object)
        && value.get("by").is_some()
        && value.get("thread_id").is_some()
    {
        let mut title: ants_proto::ThreadTitle = serde_json::from_value(value.clone())?;
        if let Some(sealed) = &title.sealed {
            let (own, xkey) = match device.encryption() {
                Ok(key) => key,
                Err(_) => return Ok(()),
            };
            if sealed.key_for(&own).is_none() {
                title.title = "[sealed]".into();
            } else {
                let sender = sender(api, base, &title.by, &sealed.device, &[title.on_behalf_of.as_ref()]).await?;
                title.title = match sealed::open_title(&title, &own, &xkey, sender.as_ref()) {
                    Opening::Opened(text) => text,
                    Opening::Unreadable => "[sealed]".into(),
                    Opening::Forged(_) => "[forged]".into(),
                };
            }
            title.sealed = None;
            *value = serde_json::to_value(title)?;
        }
        return Ok(());
    }
    if !value.get("sealed").is_some_and(serde_json::Value::is_object)
        || value.get("to").is_none()
        || value.get("from").is_none()
    {
        return Ok(());
    }
    let envelope: Envelope = serde_json::from_value(value.clone())?;
    let opening = open(api, base, device, &envelope).await?;
    let state = opening.state();
    let opened = match opening {
        Opening::Opened((_, body)) => {
            let mut opened = sealed::unopened(envelope, State::Opened);
            opened.text = body.text;
            opened.title = body.title;
            opened.quote = body.quote;
            opened.attachments = body.attachments;
            opened
        }
        _ => sealed::unopened(envelope, state),
    };
    let object = value.as_object_mut().context("message is not an object")?;
    for (key, value) in [
        ("text", serde_json::to_value(&opened.text)?),
        ("title", serde_json::to_value(&opened.title)?),
        ("quote", serde_json::to_value(&opened.quote)?),
        ("attachments", serde_json::to_value(&opened.attachments)?),
    ] {
        if value.is_null() {
            object.remove(key);
        } else {
            object.insert(key.into(), value);
        }
    }
    object.insert("sealed".into(), serde_json::to_value(state)?);
    Ok(())
}

pub(super) fn searchable(item: &serde_json::Value, grep: &str) -> bool {
    if item.get("sealed").and_then(serde_json::Value::as_str).is_some_and(|state| state != "opened") {
        return false;
    }
    let text = if item.get("approval").is_some() {
        item.get("approval")
            .and_then(|value| serde_json::from_value::<ants_proto::ApprovalDecision>(value.clone()).ok())
            .map(|approval| {
                format!("{} on {}/{}", ants_client::text::spelling(approval.verdict), approval.ant, approval.request_id)
            })
    } else if let Some(tool) = item.get("tool") {
        if let (Some(kind), Some(title)) = (
            tool.get("kind").and_then(serde_json::Value::as_str),
            tool.get("title").and_then(serde_json::Value::as_str),
        ) {
            Some(if item.get("cancelled_at").is_some() {
                format!("cancelled with its prompt: {title}")
            } else {
                format!("{kind}: {title}")
            })
        } else {
            None
        }
    } else if let Ok(decision) = serde_json::from_value::<ants_proto::ApprovalDecision>(item.clone()) {
        Some(format!("{} on {}/{}", ants_client::text::spelling(decision.verdict), decision.ant, decision.request_id))
    } else if let Ok(dead) = serde_json::from_value::<ants_proto::DeadLetter>(item.clone()) {
        dead.envelope.map(|envelope| match envelope.sealed {
            Some(sealed) => sealed::size_note(&sealed),
            None => envelope.text,
        })
    } else {
        item.get("text").and_then(serde_json::Value::as_str).map(str::to_owned)
    };
    let grep = grep.to_lowercase();
    text.is_some_and(|text| text.lines().any(|line| line.to_lowercase().contains(&grep)))
}

pub(super) async fn carrier(
    api: &HttpApi,
    base: &str,
    device: &Device,
    handle: &AttachmentHandle,
) -> Result<Option<(sealed::ContentKey, Attachment)>> {
    let AttachmentScope::Inbox(to) = &handle.scope else { return Ok(None) };
    let (secs, nanos) = handle.id.get_timestamp().context("attachment id has no timestamp")?.to_unix();
    let start = chrono::DateTime::from_timestamp(i64::try_from(secs)?, nanos)
        .context("attachment time is out of range")?
        .checked_sub_signed(chrono::Duration::minutes(5))
        .context("attachment time is out of range")?;
    let mut cursor: Option<String> = None;
    let mut seen = BTreeSet::new();
    loop {
        let tail = format!(
            "messages/search?from={}&to={}&type=message&since={}&limit=100{}",
            id(handle.from.as_str()),
            id(to.as_str()),
            id(&start.to_rfc3339()),
            cursor.as_deref().map_or_else(String::new, |cursor| format!("&cursor={}", id(cursor)))
        );
        let page: ants_proto::api::Page<serde_json::Value> =
            serde_json::from_value(call(api, request("GET", path(base, &tail), None::<()>, None)?).await?)?;
        for value in page.items {
            let Ok(envelope) = serde_json::from_value::<Envelope>(value) else { continue };
            if let Opening::Opened((key, body)) = open(api, base, device, &envelope).await?
                && let Some(reference) = body.attachments.into_iter().find(|attachment| attachment.id == handle.id)
            {
                return Ok(Some((key, reference)));
            }
        }
        let Some(next) = page.next_cursor.filter(|next| seen.insert(next.clone())) else { break };
        cursor = Some(next);
    }
    Ok(None)
}
