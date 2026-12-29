//! `ants milestone`: create milestones, invite boards to them and answer, set each board's target, change their scope
//! (adding, marking blockers, removing under a preview's digest), freeze them, grant exceptions, record, verify and sign
//! off each board's candidate, carry work over and complete them, and set each board's focus and policy
//! (`docs/design/milestones.md` §10). Each subcommand turns into one keeper request ([`Ask`]): a change
//! ([`TaskOp::Milestone`], [`TaskOp::BoardFocus`]) or a read ([`TaskReadOp`]), whose answer [`render`] prints.
//!
//! A change is asked of the keeper in `ants-server serve` or `ants-server keeper` as `ants task` asks its own
//! ([`crate::tasks::asker`]); a read goes
//! through the shared client ([`crate::shared::client`]) on the human CLI's read subject, as `ants chat` reads its
//! Milestones view. A removal the keeper refuses because its preview changed since it was approved is previewed again:
//! on a terminal the new preview is shown and its digest approved with y, which asks again; otherwise, and with
//! `--json`, the command fails with the changes and the new preview.

use ants_proto::{MilestoneOp, Requester, TaskOp, TaskOutcome, TaskReadOp, TaskReadOutcome, TaskRefusal, TaskRequest};
use anyhow::{Context as _, Result, bail};
use chrono::Utc;

use crate::connection::Nats;
pub(crate) use ants_tui::cmd::milestone::{Ask, MilestoneArgs, MilestoneCommand, Refused};

pub(crate) mod render;

/// Where `ants chat` (its Milestones Work view and `/milestone`) and the MCP `milestone` tool (ants-nu3.13, by
/// action) do what each subcommand does; `tui/parity.rs` maps `ants milestone` to `/milestone` and the view.
#[cfg(test)]
pub(crate) const PARITY: &[(&str, &str, &str)] = &[
    ("milestone create", "/milestone create", "create"),
    ("milestone list", "Work: Milestones", "list"),
    ("milestone show", "Work: Milestones, a milestone opened", "show"),
    ("milestone invite", "/milestone invite", "invite"),
    ("milestone accept", "/milestone accept", "accept"),
    ("milestone decline", "/milestone decline", "decline"),
    ("milestone leave", "/milestone leave", "leave"),
    ("milestone target set", "/milestone target set", "set_target"),
    ("milestone target tip", "/milestone target tip", "record_branch_tip"),
    ("milestone scope-add", "/milestone scope-add", "scope_add"),
    ("milestone blocker", "/milestone blocker", "set_blocker"),
    ("milestone attest-containment", "/milestone attest-containment", "attest_containment"),
    ("milestone remove", "/milestone remove, --preview for the preview", "removal_preview, remove"),
    ("milestone resolve-disarm", "/milestone resolve-disarm", "resolve_disarm"),
    ("milestone resolve-late-merge", "/milestone resolve-late-merge", "resolve_late_merge"),
    ("milestone activate", "/milestone activate", "activate"),
    ("milestone focus", "/milestone focus", "focus"),
    ("milestone policy", "/milestone policy", "policy"),
    ("milestone freeze", "/milestone freeze", "freeze"),
    ("milestone exception grant", "/milestone exception grant", "grant_exception"),
    ("milestone exception revoke", "/milestone exception revoke", "revoke_exception"),
    ("milestone candidate record", "/milestone candidate record", "candidate_record"),
    ("milestone candidate verify", "/milestone candidate verify", "candidate_verify"),
    ("milestone candidate sign-off", "/milestone candidate sign-off", "candidate_sign_off"),
    ("milestone carryover", "/milestone carryover", "carry_over"),
    ("milestone complete", "/milestone complete", "complete"),
];

/// How many times a removal whose preview changed is previewed again and approved before the command gives up.
const REPREVIEWS: usize = 3;

/// `ants milestone`: what [`exec`] prints, a line each, a changed removal preview approved with y on a terminal.
pub(crate) async fn run(nats: &Nats<'_>, args: MilestoneArgs) -> Result<()> {
    use std::io::IsTerminal as _;

    let terminal = !args.json && std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
    let approve = |lines: &[String]| {
        if !terminal {
            return None;
        }
        for line in lines {
            println!("{line}");
        }
        Some(crate::tty::confirm_on_stdout("Remove under the new digest?").ok().flatten().unwrap_or(false))
    };
    let (lines, result) = printed(Box::pin(exec(nats, args, approve)).await);
    for line in lines {
        println!("{line}");
    }
    result
}

/// What `ants milestone` prints on stdout for what [`exec`] gave, and how it exits: a refusal with `--json` prints
/// its JSON and fails all the same.
pub(crate) fn printed(outcome: Result<Vec<String>>) -> (Vec<String>, Result<()>) {
    match outcome {
        Ok(lines) => (lines, Ok(())),
        Err(e) => match e.downcast_ref::<Refused>() {
            Some(Refused { json: Some(json), .. }) => (vec![json.clone()], Err(e)),
            _ => (Vec::new(), Err(e)),
        },
    }
}

/// What `args` print, a line each, or why the keeper refused, as [`Refused`]. A removal refused because its preview
/// changed is previewed again and asked again under the new digest while `approve`, shown the changes and the new
/// preview, approves it: `approve` answers None when it showed nothing and asked nothing, and a refusal it was shown
/// and declined fails without its lines again.
pub(crate) async fn exec(
    nats: &Nats<'_>,
    args: MilestoneArgs,
    mut approve: impl FnMut(&[String]) -> Option<bool>,
) -> Result<Vec<String>> {
    let MilestoneArgs { command, json } = args;
    let ask = command.ask(&nats.me.id, Utc::now()).map_err(anyhow::Error::msg)?;
    let (connection, js) = nats.connect("ants-cli").await?;
    let client = || {
        crate::shared::client(nats, connection.clone(), "ants-cli").with_context(|| {
            format!(
                "the credentials of {} may not ask the keeper for what it computes of the tasks: a human's \
                 credentials do, `ants renew` renewing older ones",
                nats.me.id
            )
        })
    };
    let mut op = match ask {
        Ask::Read(op) => return read(&client()?, op, json).await,
        Ask::Change(op) => op,
    };
    let asker = crate::tasks::asker(nats, &connection, &js).await?;
    let mut previewed = 0;
    loop {
        let request = TaskRequest::new(&Requester::Human(nats.me.id.clone()), op.clone());
        let answer = asker.ask(&request).await.context("asking to change the milestones")?;
        let Some(outcome) = answer else { return crate::tasks::outcome(None).map(|_| Vec::new()) };
        let refused = match &outcome {
            TaskOutcome::MilestoneApplied { .. } | TaskOutcome::FocusApplied { .. } => {
                return Ok(if json { vec![serde_json::to_string(&outcome)?] } else { render::outcome(&outcome) });
            }
            TaskOutcome::Refused { refusal } => refusal,
            other => bail!(Refused { json: json.then(|| json_of(other)), text: render::outcome(other).join("\n") }),
        };
        let removal = match (&mut op, refused) {
            (TaskOp::Milestone(MilestoneOp::RemoveTasks { milestone, tasks, removal }), invalidated)
                if matches!(invalidated, TaskRefusal::RemovalPreviewInvalidated { .. }) && previewed < REPREVIEWS =>
            {
                Some((milestone.clone(), tasks.clone(), removal))
            }
            _ => None,
        };
        let Some((milestone, tasks, removal)) = removal else {
            bail!(Refused { json: json.then(|| json_of(&outcome)), text: render::refused(refused).join("\n") });
        };
        previewed += 1;
        let preview_op = TaskReadOp::RemovalPreview { milestone, tasks, request_exclusion: removal.request_exclusion };
        let fresh = read_outcome(&client()?, preview_op).await.context("previewing the removal again")?;
        let TaskReadOutcome::RemovalPreview(preview) = &fresh else {
            let text = render::refused(refused).join("\n");
            bail!(Refused { json: json.then(|| json_of(&outcome)), text });
        };
        let mut lines = render::refused(refused);
        lines.pop();
        lines.push("the removal previewed again:".to_owned());
        lines.extend(render::preview(preview));
        let approved = if json { None } else { approve(&lines) };
        if approved != Some(true) {
            let both = serde_json::json!({ "outcome": outcome, "preview": preview });
            let text = if approved.is_some() { "nothing removed".to_owned() } else { lines.join("\n") };
            bail!(Refused { json: json.then(|| both.to_string()), text });
        }
        removal.preview_digest.clone_from(&preview.preview_digest);
    }
}

/// What the keeper answers read `op`, printed.
async fn read(client: &ants_client::client::Client, op: TaskReadOp, json: bool) -> Result<Vec<String>> {
    let outcome = read_outcome(client, op).await.context("reading the milestones")?;
    let lines = match &outcome {
        TaskReadOutcome::Denied(denial) => {
            bail!(Refused { json: json.then(|| json_of(&outcome)), text: render::denial(denial) })
        }
        _ if json => return Ok(vec![json_of(&outcome)]),
        TaskReadOutcome::Milestones(list) => render::list(list),
        TaskReadOutcome::Milestone(snapshot) => render::show(snapshot),
        TaskReadOutcome::RemovalPreview(preview) => render::preview(preview),
        TaskReadOutcome::TaskWhy(why) => render::why(why),
        TaskReadOutcome::ReviewBlockers { .. } => bail!("review blockers are shown on the task board"),
        TaskReadOutcome::ResultStacks(_) => bail!("the keeper returned result stack evidence for a milestone read"),
    };
    Ok(lines)
}

/// What the keeper answers read `op`, within its wait.
pub(crate) async fn read_outcome(client: &ants_client::client::Client, op: TaskReadOp) -> Result<TaskReadOutcome> {
    read_within(client, op, ants_client::client::milestones::TASKREAD_WAIT + std::time::Duration::from_secs(1)).await
}

/// What the keeper answers read `op` within `wait`.
pub(crate) async fn read_within(
    client: &ants_client::client::Client,
    op: TaskReadOp,
    wait: std::time::Duration,
) -> Result<TaskReadOutcome> {
    let answer = tokio::time::timeout(wait, client.read_tasks(op)).await;
    Ok(answer.ok().context("no answer from the task keeper: `ants doctor` checks it")??)
}

fn json_of(value: &impl serde::Serialize) -> String {
    serde_json::to_string(value).unwrap_or_default()
}

#[cfg(test)]
mod tests;
