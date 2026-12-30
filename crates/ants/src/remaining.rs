//! Remaining user operations over the public service.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{IsTerminal, Write};

use ants_client::api::Api;
use ants_proto::{
    Act, ActAnswer, AssistantGrant, Confirmations, FocusOp, MilestoneOp, PreAllow, SaveTrailRequest, SavedTrail,
    TaskChange, TaskOp, TaskRequest, TrailChange, UserId,
};
use anyhow::{Context, Result, bail};

use crate::http::HttpApi;
use crate::remote::{Device, call, client, flag, output, path, request, task_outcome, value, words};

fn required(args: &[String], name: &str) -> Result<String> {
    value(args, name).with_context(|| format!("give {name}"))
}

fn at(args: &[String], name: &str) -> Result<Option<chrono::DateTime<chrono::Utc>>> {
    value(args, name)
        .map(|v| chrono::DateTime::parse_from_rfc3339(&v).map(|v| v.with_timezone(&chrono::Utc)))
        .transpose()
        .context("invalid RFC 3339 time")
}

fn relative_or_time(text: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    if let Ok(value) = chrono::DateTime::parse_from_rfc3339(text) {
        return Ok(value.with_timezone(&chrono::Utc));
    }
    let duration = ants_proto::duration::parse(text).map_err(anyhow::Error::msg)?;
    Ok(chrono::Utc::now() + chrono::TimeDelta::from_std(duration)?)
}

fn list(args: &[String], name: &str) -> Vec<String> {
    args.windows(2).filter(|pair| pair[0] == name).map(|pair| pair[1].clone()).collect()
}

fn parsed<T: std::str::FromStr>(args: &[String], name: &str) -> Result<Option<T>>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    value(args, name).map(|v| v.parse()).transpose().map_err(Into::into)
}

pub(crate) async fn board(api: &HttpApi, base: &str, args: &[String]) -> Result<()> {
    use ants_proto::{Board, BoardPrefix, BoardWrite};
    let words = words(args);
    let op = words.first().context("give a board operation")?;
    let prefix: BoardPrefix = words.get(1).context("give a board")?.parse()?;
    let mut write = BoardWrite::default();
    if op == "create" {
        write.prefix = Some(prefix.clone());
        write.title = Some(required(args, "--title")?);
        write.team = Some(required(args, "--team")?.parse()?);
    }
    if op == "create" || op == "set" {
        if op == "set" {
            write.title = value(args, "--title");
            write.team = parsed(args, "--team")?;
        }
        write.owner = parsed(args, "--owner")?;
        if let Some(description) = value(args, "--description") {
            write.description = Some(Some(description));
        } else if flag(args, "--no-description") {
            write.description = Some(None);
        }
        if let Some(channel) = value(args, "--channel") {
            write.channel = Some(Some(channel.parse()?));
        } else if flag(args, "--no-channel") {
            write.channel = Some(None);
        }
        let reviews = list(args, "--review");
        if flag(args, "--no-reviews") {
            anyhow::ensure!(reviews.is_empty(), "--review and --no-reviews cannot be combined");
            write.reviews = Some(None);
        } else if !reviews.is_empty() {
            let rules = reviews.iter().map(|review| board_review(review)).collect::<Result<Vec<_>>>()?;
            ants_proto::check_reviews(&rules).map_err(anyhow::Error::msg)?;
            write.reviews = Some(Some(rules));
        }
        if op == "set" {
            anyhow::ensure!(!write.is_empty(), "give a board change");
        }
    }
    let tail = if op == "create" {
        path(base, "boards")
    } else if op == "set" {
        path(base, &format!("boards/{}", ants_proto::api::encode_query(prefix.as_str())))
    } else {
        path(base, &format!("boards/{}/{}", ants_proto::api::encode_query(prefix.as_str()), op))
    };
    let key = uuid::Uuid::now_v7().to_string();
    let (method, body): (&str, Option<BoardWrite>) = match op.as_str() {
        "create" => ("POST", Some(write)),
        "set" => ("PUT", Some(write)),
        "pause" | "resume" => ("POST", None),
        _ => bail!("unsupported board operation {op}"),
    };
    let mut req = request(method, tail, body, Some(&key))?;
    if op != "create" {
        let board = path(base, &format!("boards/{}", ants_proto::api::encode_query(prefix.as_str())));
        let (_, revision) = super::remote::revision_read::<Board>(api, &board).await?;
        if let Some(revision) = revision {
            req = req.header("If-Match", revision);
        }
    }
    output(call(api, req).await?)
}

fn board_review(value: &str) -> Result<ants_proto::ReviewRule> {
    let (aspect, by) = value.split_once('=').context("give --review ASPECT=WHO[,ALTERNATE]")?;
    let (by, alternate) = match by.split_once(',') {
        Some((by, alternate)) => (by, Some(super::remote::assignee(alternate)?)),
        None => (by, None),
    };
    Ok(ants_proto::ReviewRule { aspect: aspect.to_owned(), by: super::remote::assignee(by)?, alternate })
}

pub(crate) async fn task(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let op = words.first().context("give a task operation")?;
    let task = words.get(1).context("give a task")?.parse()?;
    let mut changes = Vec::new();
    match op.as_str() {
        "update" => {
            let (title, body, acceptance) =
                (value(args, "--title"), value(args, "--body"), value(args, "--acceptance"));
            let kind =
                value(args, "--kind").map(|v| serde_json::from_value(serde_json::Value::String(v))).transpose()?;
            let no_trail = if flag(args, "--no-trail") {
                Some(true)
            } else if flag(args, "--trail") {
                Some(false)
            } else {
                None
            };
            if title.is_some() || body.is_some() || acceptance.is_some() || kind.is_some() || no_trail.is_some() {
                changes.push(TaskChange::Edited { title, body, acceptance, kind, no_trail });
            }
            if let Some(priority) = parsed(args, "--priority")? {
                changes.push(TaskChange::Prioritized { priority });
            }
            if let Some(area) = value(args, "--area") {
                changes.push(TaskChange::AreaSet { area: if area.is_empty() { None } else { Some(area) } });
            }
            if let Some(who) = value(args, "--assignee") {
                changes.push(TaskChange::Assigned {
                    to: Some(super::remote::assignee(&who)?),
                    recoverable: flag(args, "--recoverable"),
                });
            }
            anyhow::ensure!(!changes.is_empty(), "give a task field to update");
        }
        "add-reference" => {
            let label = words.get(2).context("give a reference label")?.clone();
            let url = words.get(3).context("give a reference URL")?.clone();
            changes.push(TaskChange::Linked { link: ants_proto::Link::Reference { label, url } });
        }
        "remove-reference" => {
            changes.push(TaskChange::ReferenceRemoved { url: words.get(2).context("give a reference URL")?.clone() });
        }
        "add-dependency" | "remove-dependency" => {
            let on =
                value(args, "--on").or_else(|| words.get(2).cloned()).context("give a dependency task")?.parse()?;
            let kind = value(args, "--kind").unwrap_or_else(|| "blocks".into());
            let kind = ants_proto::DepKind::named_for_change(&kind).context("dependency kind is blocks or related")?;
            let dep = ants_proto::Dependency { kind, on };
            changes.push(if op == "add-dependency" {
                TaskChange::DependencyAdded { dep }
            } else {
                TaskChange::DependencyRemoved { dep }
            });
        }
        "defer" => changes.push(TaskChange::Deferred {
            until: relative_or_time(&words.get(2).cloned().or_else(|| value(args, "--until")).context("give a time")?)?,
        }),
        "undefer" => changes.push(TaskChange::Undeferred),
        "accept" => changes.push(TaskChange::Accepted),
        "reopen" => changes.push(TaskChange::Reopened { reason: value(args, "--reason") }),
        "note" => changes.push(TaskChange::Noted {
            note: words
                .get(2..)
                .filter(|v| !v.is_empty())
                .map(|v| v.join(" "))
                .or_else(|| value(args, "--note"))
                .context("give a note")?,
        }),
        "supply-input" => {
            let history = client(api, base, human).task(&task).await?.context("task not found")?;
            let input = words.get(2..).filter(|v| !v.is_empty()).map(|v| v.join(" ")).context("give input")?;
            let req = TaskRequest::supply_input(
                &ants_proto::Requester::Human(human.clone()),
                &history.task,
                parsed(args, "--wait-revision")?,
                input,
            )?;
            return task_outcome(client(api, base, human).ask_task(&req).await?);
        }
        "handoff" | "hold" | "resume" | "abandon" => return task_result(api, base, human, args).await,
        _ => bail!("unsupported task operation {op}"),
    }
    let mut outcome = None;
    for change in changes {
        let req = TaskRequest::new(
            &ants_proto::Requester::Human(human.clone()),
            TaskOp::Change { task: task.clone(), change },
        );
        outcome = client(api, base, human).ask_task(&req).await?;
        if matches!(outcome, Some(ants_proto::TaskOutcome::Refused { .. } | ants_proto::TaskOutcome::Changed { .. })) {
            break;
        }
    }
    task_outcome(outcome)
}

async fn task_result(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let op = words.first().context("give a task result operation")?;
    let task = words.get(1).context("give a task")?.parse()?;
    let action = match op.as_str() {
        "handoff" => ants_proto::ResultAction::Handoff { task: words.get(2).context("give a target task")?.parse()? },
        "hold" => ants_proto::ResultAction::Hold {
            reason: required(args, "--reason")?,
            until: relative_or_time(&required(args, "--until")?)?,
        },
        "resume" => ants_proto::ResultAction::Resume,
        _ => ants_proto::ResultAction::Abandon { reason: required(args, "--reason")? },
    };
    let history = client(api, base, human).task(&task).await?.context("task not found")?;
    let url = value(args, "--pr")
        .or_else(|| {
            history.task.links.iter().rev().find_map(|link| {
                if let ants_proto::Link::PullRequest { url, .. } = link { Some(url.clone()) } else { None }
            })
        })
        .context("give --pr; task has no pull request")?;
    let req = TaskRequest::new(
        &ants_proto::Requester::Human(human.clone()),
        TaskOp::Change { task, change: TaskChange::ResultResponsibility { url, action } },
    );
    task_outcome(client(api, base, human).ask_task(&req).await?)
}

pub(crate) async fn milestone(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let op = words.first().context("give a milestone operation")?;
    let reason = || required(args, "--reason");
    let board = || -> Result<ants_proto::BoardPrefix> {
        value(args, "--board").or_else(|| words.get(2).cloned()).context("give a board")?.parse().map_err(Into::into)
    };
    let milestone =
        || -> Result<ants_proto::MilestoneId> { words.get(1).context("give a milestone")?.parse().map_err(Into::into) };
    let task = || -> Result<ants_proto::TaskId> {
        value(args, "--task").or_else(|| words.get(2).cloned()).context("give a task")?.parse().map_err(Into::into)
    };
    let tasks = || -> Result<Vec<ants_proto::TaskId>> {
        let tasks = if list(args, "--task").is_empty() {
            words.iter().skip(2).cloned().collect::<Vec<_>>()
        } else {
            list(args, "--task")
        };
        tasks.into_iter().map(|v| v.parse().map_err(Into::into)).collect()
    };
    let terms = |reason, preview_digest| milestone_terms(human, args, reason, preview_digest);
    let op = match op.as_str() {
        "create" => {
            let name = words.get(1).context("give a milestone name")?.clone();
            MilestoneOp::Create {
                name,
                board: board()?,
                release_version: value(args, "--release-version"),
                local_owner: parsed(args, "--owner")?,
            }
        }
        "invite" => MilestoneOp::Invite { milestone: milestone()?, board: board()? },
        "accept" | "decline" => MilestoneOp::Respond {
            milestone: milestone()?,
            board: board()?,
            response: if op == "accept" {
                ants_proto::InviteResponse::Accept
            } else {
                ants_proto::InviteResponse::Decline
            },
            release_version: value(args, "--release-version"),
            local_owner: parsed(args, "--owner")?,
            reason: value(args, "--reason"),
        },
        "leave" | "remove" | "resolve-late-merge" => return milestone_remove(api, base, human, args).await,
        "scope-add" => MilestoneOp::ScopeAdd {
            milestone: milestone()?,
            tasks: tasks()?,
            blocker: flag(args, "--blocker"),
            reason: value(args, "--reason"),
        },
        "blocker" => MilestoneOp::SetBlocker {
            milestone: milestone()?,
            task: task()?,
            blocker: !flag(args, "--unset"),
            reason: reason()?,
        },
        "target" | "attest-containment" | "resolve-disarm" => return milestone_evidence(api, base, human, args).await,
        "activate" => MilestoneOp::Activate { milestone: milestone()?, reason: value(args, "--reason") },
        "freeze" => MilestoneOp::Freeze { milestone: milestone()?, reason: reason()? },
        "complete" => MilestoneOp::Complete { milestone: milestone()?, reason: value(args, "--reason") },
        "focus" | "policy" | "exception" => return milestone_focus(api, base, human, args).await,
        "candidate" => return milestone_candidate(api, base, human, args).await,
        "carryover" => {
            let reason = reason()?;
            let terms = terms(reason.clone(), None)?;
            let to = if flag(args, "--backlog") {
                None
            } else {
                Some(value(args, "--to").context("give --to or --backlog")?.parse()?)
            };
            MilestoneOp::CarryOver {
                milestone: milestone()?,
                tasks: tasks()?,
                to,
                reason,
                approvals: terms.approvals,
                candidate_decisions: terms.candidate_decisions,
            }
        }
        _ => bail!("unsupported milestone operation {op}"),
    };
    task_outcome(
        client(api, base, human)
            .ask_task(&TaskRequest::new(&ants_proto::Requester::Human(human.clone()), TaskOp::Milestone(op)))
            .await?,
    )
}

async fn milestone_remove(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let milestone =
        || -> Result<ants_proto::MilestoneId> { words.get(1).context("give a milestone")?.parse().map_err(Into::into) };
    let task = || -> Result<ants_proto::TaskId> {
        value(args, "--task").or_else(|| words.get(2).cloned()).context("give a task")?.parse().map_err(Into::into)
    };
    let tasks = || -> Result<Vec<ants_proto::TaskId>> {
        let values = if list(args, "--task").is_empty() {
            words.iter().skip(2).cloned().collect()
        } else {
            list(args, "--task")
        };
        values.into_iter().map(|v| v.parse().map_err(Into::into)).collect()
    };
    let op = match words.first().map(String::as_str) {
        Some("leave") => {
            let reason = required(args, "--reason")?;
            let removal = value(args, "--preview-digest")
                .map(|digest| milestone_terms(human, args, reason.clone(), Some(digest)))
                .transpose()?;
            MilestoneOp::Leave {
                milestone: milestone()?,
                board: value(args, "--board").or_else(|| words.get(2).cloned()).context("give a board")?.parse()?,
                reason,
                removal,
            }
        }
        Some("remove") => {
            let milestone = milestone()?;
            let tasks = tasks()?;
            if flag(args, "--preview") {
                return output(
                    client(api, base, human)
                        .removal_preview(&milestone, &tasks, flag(args, "--request-exclusion"))
                        .await?,
                );
            }
            MilestoneOp::RemoveTasks {
                milestone,
                tasks,
                removal: milestone_terms(
                    human,
                    args,
                    required(args, "--reason")?,
                    Some(required(args, "--preview-digest")?),
                )?,
            }
        }
        Some("resolve-late-merge") => {
            let follow_ups = list(args, "--follow-up")
                .into_iter()
                .map(|raw| {
                    let (board, title) = raw.split_once('=').context("follow-up: BOARD=TITLE")?;
                    Ok(ants_proto::FollowUpDraft { board: board.parse()?, draft: ants_proto::TaskDraft::new(title, 2) })
                })
                .collect::<Result<Vec<_>>>()?;
            MilestoneOp::ResolveLateMerge {
                milestone: milestone()?,
                task: task()?,
                removal_seq: parsed(args, "--removal-seq")?,
                pr_url: required(args, "--pr")?,
                action: serde_json::from_value(serde_json::Value::String(required(args, "--action")?))?,
                reason: required(args, "--reason")?,
                follow_ups,
            }
        }
        _ => bail!("unsupported milestone removal operation"),
    };
    task_outcome(
        client(api, base, human)
            .ask_task(&TaskRequest::new(&ants_proto::Requester::Human(human.clone()), TaskOp::Milestone(op)))
            .await?,
    )
}

fn milestone_terms(
    human: &UserId,
    args: &[String],
    reason: String,
    preview_digest: Option<String>,
) -> Result<ants_proto::RemovalTerms> {
    use ants_proto::{CandidateDecision, ScopeApproval};
    let now = chrono::Utc::now();
    let approvals = list(args, "--approve")
        .into_iter()
        .map(|board| Ok((board.parse()?, ScopeApproval { by: human.clone(), at: now })))
        .collect::<Result<BTreeMap<_, _>>>()?;
    let mut candidate_decisions = BTreeMap::new();
    for raw in list(args, "--void-candidate") {
        let (board, candidate) = raw.split_once('=').context("candidate: BOARD=VERSION@COMMIT")?;
        let (version, commit) = candidate.split_once('@').context("candidate: BOARD=VERSION@COMMIT")?;
        candidate_decisions.insert(
            board.parse()?,
            CandidateDecision {
                version: version.into(),
                commit: commit.into(),
                by: human.clone(),
                at: now,
                reason: value(args, "--void-reason").unwrap_or_else(|| reason.clone()),
            },
        );
    }
    let follow_ups = list(args, "--follow-up")
        .into_iter()
        .map(|raw| {
            let (board, title) = raw.split_once('=').context("follow-up: BOARD=TITLE")?;
            Ok(ants_proto::FollowUpDraft { board: board.parse()?, draft: ants_proto::TaskDraft::new(title, 2) })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(ants_proto::RemovalTerms {
        reason,
        preview_digest: preview_digest.unwrap_or_default(),
        request_exclusion: flag(args, "--request-exclusion"),
        approvals,
        candidate_decisions,
        action: value(args, "--action")
            .map(|v| serde_json::from_value(serde_json::Value::String(v)))
            .transpose()?
            .unwrap_or_default(),
        follow_ups,
    })
}

async fn milestone_focus(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let reason = || required(args, "--reason");
    let op = match words.first().map(String::as_str) {
        Some("focus") => {
            let board = words.get(1).context("give a board")?.parse()?;
            let milestone = if flag(args, "--none") {
                None
            } else {
                Some(words.get(2).context("give a milestone or --none")?.parse()?)
            };
            TaskOp::BoardFocus(FocusOp::SetFocus { board, milestone, reason: reason()? })
        }
        Some("policy") => {
            let board = words.get(1).context("give a board")?.parse()?;
            let switch = |name| match value(args, name).as_deref() {
                Some("on") => Ok(true),
                Some("off") => Ok(false),
                _ => bail!("give {name} on or off"),
            };
            TaskOp::BoardFocus(FocusOp::SetPolicy {
                board,
                spillover: switch("--spillover")?,
                backlog: switch("--backlog")?,
            })
        }
        Some("exception") => {
            let sub = words.get(1).context("give exception grant or revoke")?;
            let milestone = words.get(2).context("give a milestone")?.parse()?;
            let task = words.get(3).context("give a task")?.parse()?;
            let change = match sub.as_str() {
                "grant" => MilestoneOp::GrantException { milestone, task, reason: reason()? },
                "revoke" => MilestoneOp::RevokeException { milestone, task, reason: reason()? },
                _ => bail!("unsupported exception operation {sub}"),
            };
            TaskOp::Milestone(change)
        }
        _ => bail!("unsupported milestone focus operation"),
    };
    task_outcome(
        client(api, base, human).ask_task(&TaskRequest::new(&ants_proto::Requester::Human(human.clone()), op)).await?,
    )
}

async fn milestone_evidence(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    use ants_proto::{DisarmDraft, EvidenceTarget};
    let words = words(args);
    let now = chrono::Utc::now();
    let op = match words.first().map(String::as_str) {
        Some("target") => {
            let sub = words.get(1).context("give target set or tip")?;
            let milestone = words.get(2).context("give a milestone")?.parse()?;
            let board = words.get(3).context("give a board")?.parse()?;
            match sub.as_str() {
                "set" => MilestoneOp::SetBoardTarget {
                    milestone,
                    board,
                    repo: required(args, "--repo")?,
                    branch: required(args, "--branch")?,
                    tip: value(args, "--tip")
                        .map(|sha| {
                            Ok::<_, anyhow::Error>(ants_proto::BranchTip {
                                sha,
                                as_of: at(args, "--tip-as-of")?.unwrap_or(now),
                            })
                        })
                        .transpose()?,
                },
                "tip" => MilestoneOp::RecordBranchTip {
                    milestone,
                    board,
                    tip: ants_proto::BranchTip {
                        sha: words.get(4).context("give a commit")?.clone(),
                        as_of: at(args, "--as-of")?.unwrap_or(now),
                    },
                },
                _ => bail!("unsupported target operation {sub}"),
            }
        }
        Some("attest-containment") => {
            let milestone = words.get(1).context("give a milestone")?.parse()?;
            let task: ants_proto::TaskId =
                value(args, "--task").or_else(|| words.get(2).cloned()).context("give a task")?.parse()?;
            let observed_at = at(args, "--observed-at")?.unwrap_or(now);
            let target = if let Some(candidate) = value(args, "--candidate") {
                let (version, commit) = candidate.split_once('@').context("candidate: VERSION@COMMIT")?;
                EvidenceTarget::Candidate { version: version.into(), commit: commit.into() }
            } else if let Some(repo) = value(args, "--repo") {
                EvidenceTarget::Branch {
                    repo,
                    branch: required(args, "--branch")?,
                    tip_sha: value(args, "--tip"),
                    tip_as_of: value(args, "--tip")
                        .map(|_| at(args, "--tip-as-of").map(|v| v.unwrap_or(observed_at)))
                        .transpose()?,
                }
            } else {
                EvidenceTarget::Unset
            };
            MilestoneOp::AttestContainment {
                milestone,
                board: task.board(),
                task,
                pr_url: required(args, "--pr")?,
                landing_commit: required(args, "--landing-commit")?,
                target,
                observed_at,
                note: value(args, "--note"),
            }
        }
        Some("resolve-disarm") => {
            let reason = required(args, "--reason")?;
            let resolution = if let Some(head) = value(args, "--observed-head") {
                DisarmDraft::ObservedDisarmed { head, observed_at: at(args, "--observed-at")?.unwrap_or(now), reason }
            } else if flag(args, "--accept-risk") {
                DisarmDraft::AcceptedRisk { reason }
            } else {
                bail!("give --observed-head or --accept-risk")
            };
            MilestoneOp::ResolveDisarm {
                milestone: words.get(1).context("give a milestone")?.parse()?,
                task: value(args, "--task").or_else(|| words.get(2).cloned()).context("give a task")?.parse()?,
                removal_seq: parsed(args, "--removal-seq")?,
                pr_url: required(args, "--pr")?,
                resolution,
            }
        }
        _ => bail!("unsupported milestone evidence operation"),
    };
    task_outcome(
        client(api, base, human)
            .ask_task(&TaskRequest::new(&ants_proto::Requester::Human(human.clone()), TaskOp::Milestone(op)))
            .await?,
    )
}

async fn milestone_candidate(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let sub = words.get(1).context("give candidate record, verify or sign-off")?;
    let milestone = words.get(2).context("give a milestone")?.parse()?;
    let board = words.get(3).context("give a board")?.parse()?;
    let version = words.get(4).context("give a version")?.clone();
    let commit = words.get(5).context("give a commit")?.clone();
    let op = match sub.as_str() {
        "record" => MilestoneOp::RecordCandidate { milestone, board, version, commit },
        "verify" => {
            let values = list(args, "--task");
            let verified_tasks = values.iter().map(|v| v.parse()).collect::<std::result::Result<BTreeSet<_>, _>>()?;
            anyhow::ensure!(verified_tasks.len() == values.len(), "a verification names each task once");
            MilestoneOp::VerifyCandidate {
                milestone,
                board,
                version,
                commit,
                verified_tasks,
                observed_at: at(args, "--observed-at")?.unwrap_or_else(chrono::Utc::now),
                note: value(args, "--note"),
            }
        }
        "sign-off" => {
            MilestoneOp::SignOffCandidate { milestone, board, version, commit, reason: value(args, "--reason") }
        }
        _ => bail!("unsupported candidate operation {sub}"),
    };
    task_outcome(
        client(api, base, human)
            .ask_task(&TaskRequest::new(&ants_proto::Requester::Human(human.clone()), TaskOp::Milestone(op)))
            .await?,
    )
}

pub(crate) async fn assistant(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: &Device,
    args: &[String],
) -> Result<()> {
    output(assistant_value(api, base, human, device, args).await?)
}

pub(crate) async fn assistant_text(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: &Device,
    args: &[String],
) -> Result<String> {
    let value = assistant_value(api, base, human, device, args).await?;
    let words = words(args);
    let op = words.first().map_or("show", String::as_str);
    let target = words.get(1).map_or(human.as_str(), String::as_str);
    Ok(match op {
        "show" => {
            let standing: ants_proto::api::AssistantStanding = serde_json::from_value(value)?;
            if let Some(reason) = standing.refused {
                format!("{target} has no verified assistant: {reason}")
            } else if let Some(assistant) = standing.assistant {
                let verification = if standing.verified { "verified" } else { "not verified" };
                format!("{target} has assistant {assistant} ({verification})")
            } else {
                format!("{target} has no assistant")
            }
        }
        "allow" => {
            let record: PreAllow = serde_json::from_value(value)?;
            if record.rules.is_empty() {
                format!("{human} has no pre-allow rules")
            } else {
                format!(
                    "decisions of {} for {human} take effect unconfirmed on: {}",
                    record.assistant,
                    record.rules.join(", ")
                )
            }
        }
        "set" | "clear" | "seal" => {
            let record: AssistantGrant = serde_json::from_value(value)?;
            match record.assistant {
                Some(assistant) => format!("{human} has assistant {assistant}"),
                None => format!("{human} has no assistant"),
            }
        }
        "confirm" if words.len() == 1 => {
            let held: ants_proto::api::AssistantHeld = serde_json::from_value(value)?;
            let mut acts = held
                .orders
                .into_iter()
                .map(|order| Act::Order { machine: order.machine, ant: order.ant, id: order.id }.qualified())
                .collect::<Vec<_>>();
            acts.extend(held.decisions.into_iter().map(|decision| decision.act.qualified()));
            if acts.is_empty() {
                format!("no decision or order of an assistant waits for {human} to confirm it")
            } else {
                acts.join(", ")
            }
        }
        "confirm" => {
            let verb = if flag(args, "--deny") { "denied" } else { "confirmed" };
            format!("{verb}: {target}")
        }
        _ => bail!("unsupported assistant operation {op}"),
    })
}

pub(crate) async fn assistant_value(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: &Device,
    args: &[String],
) -> Result<serde_json::Value> {
    let words = words(args);
    let op = words.first().map_or("show", String::as_str);
    let root = format!("humans/{}/assistant", id(human.as_str()));
    match op {
        "show" => {
            let target = words.get(1).cloned().unwrap_or_else(|| human.to_string());
            let standing =
                call(api, request("GET", path(base, &format!("assistants/{}", id(&target))), None::<()>, None)?)
                    .await?;
            Ok(standing)
        }
        "set" | "clear" => {
            let ant = if op == "set" { Some(words.get(1).context("give an ant")?.parse()?) } else { None };
            let current: Option<AssistantGrant> = previous(api, base, &root).await?;
            let mut grant = AssistantGrant::new(
                human.clone(),
                ant,
                issued(current.as_ref().map(|v| v.issued_at)),
                device.jwt.clone(),
            );
            grant.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&grant.signed())?);
            let tail = path(base, &root);
            put(api, &tail, &grant, None).await
        }
        "allow" => {
            let previous: Option<PreAllow> = previous(api, base, &format!("{root}/pre-allow")).await?;
            let standing =
                call(api, request("GET", path(base, &format!("assistants/{}", id(human.as_str()))), None::<()>, None)?)
                    .await?;
            let standing: ants_proto::api::AssistantStanding = serde_json::from_value(standing)?;
            let assistant = standing.assistant.context("no assistant is designated")?;
            let mut rules =
                previous.as_ref().filter(|v| v.assistant == assistant).map_or_else(Vec::new, |v| v.rules.clone());
            if flag(args, "--clear") {
                rules.clear();
            }
            for rule in &words[1..] {
                if flag(args, "--remove") {
                    rules.retain(|v| v != rule);
                } else if !rules.contains(rule) {
                    rules.push(rule.clone());
                }
            }
            if words.len() == 1 && !flag(args, "--clear") {
                return Ok(serde_json::to_value(
                    previous.filter(|record| record.assistant == assistant).unwrap_or_else(|| {
                        PreAllow::new(human.clone(), assistant, rules, chrono::Utc::now(), device.jwt.clone())
                    }),
                )?);
            }
            let mut record = PreAllow::new(
                human.clone(),
                assistant,
                rules,
                issued(previous.as_ref().map(|v| v.issued_at)),
                device.jwt.clone(),
            );
            record.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&record.signed())?);
            put(api, &path(base, &format!("{root}/pre-allow")), &record, None).await
        }
        "confirm" => assistant_confirm(api, base, human, device, args).await,
        "seal" => {
            let target = words.get(1).context("give seal on or off")?;
            let current: AssistantGrant = previous(api, base, &root).await?.context("no assistant is designated")?;
            anyhow::ensure!(current.assistant.is_some(), "no assistant is designated");
            let sealing = if target == "on" {
                let key = value(args, "--key")
                    .context("give --key; local assistant key access belongs to ants-node")?
                    .parse()?;
                Some(ants_proto::SealingDevice { device: ants_proto::DeviceId::generate(), xkey: key })
            } else if target == "off" {
                None
            } else {
                bail!("unsupported seal operation {target}")
            };
            let mut grant = AssistantGrant::new(
                human.clone(),
                current.assistant,
                issued(Some(current.issued_at)),
                device.jwt.clone(),
            )
            .with_sealing(sealing);
            grant.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&grant.signed())?);
            put(api, &path(base, &root), &grant, None).await
        }
        "enable" | "disable" | "key" => bail!("assistant {op} is local/operator-owned; use ants-node"),
        _ => bail!("unsupported assistant operation {op}"),
    }
}

async fn assistant_confirm(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: &Device,
    args: &[String],
) -> Result<serde_json::Value> {
    let words = words(args);
    let root = format!("humans/{}/assistant", id(human.as_str()));
    let held: ants_proto::api::AssistantHeld = serde_json::from_value(
        call(api, request("GET", path(base, &format!("{root}/held")), None::<()>, None)?).await?,
    )?;
    if words.len() == 1 {
        return Ok(serde_json::to_value(held)?);
    }
    let qualified = words.get(1).context("give an act")?;
    let (assistant, act, until) = held
        .decisions
        .into_iter()
        .find(|v| v.act.qualified() == *qualified)
        .map(|v| (v.assistant, v.act, v.request.expires_at))
        .or_else(|| {
            held.orders
                .into_iter()
                .find(|v| {
                    let act = Act::Order { machine: v.machine.clone(), ant: v.ant.clone(), id: v.id };
                    act.qualified() == *qualified
                })
                .map(|v| {
                    (
                        v.admin.clone(),
                        Act::Order { machine: v.machine.clone(), ant: v.ant.clone(), id: v.id },
                        v.sent_at + ants_proto::ORDER_HOLD,
                    )
                })
        })
        .context("act not found or no longer pending")?;
    assistant_record(
        api,
        base,
        human,
        device,
        &assistant,
        (act, until),
        if flag(args, "--deny") { ActAnswer::Deny } else { ActAnswer::Confirm },
    )
    .await
}

pub(crate) async fn assistant_answer(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: &Device,
    held: &ants_tui::held::Item,
    answer: ActAnswer,
) -> Result<String> {
    let assistant = held.assistant();
    let act = held.act();
    assistant_record(api, base, human, device, assistant, (act.clone(), held.expires_at()), answer).await?;
    let verb = match answer {
        ActAnswer::Confirm => "confirmed",
        ActAnswer::Deny => "denied",
    };
    Ok(format!("{verb}: {assistant}'s {}", act.qualified()))
}

async fn assistant_record(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: &Device,
    assistant: &UserId,
    (act, until): (Act, chrono::DateTime<chrono::Utc>),
    answer: ActAnswer,
) -> Result<serde_json::Value> {
    let root = format!("humans/{}/assistant", id(human.as_str()));
    let previous: Option<Confirmations> = previous(api, base, &format!("{root}/confirmations")).await?;
    let acts = Confirmations::answering(
        previous.as_ref().map_or(&[], |v| &v.acts),
        assistant,
        act.clone(),
        answer,
        until,
        chrono::Utc::now(),
    );
    let mut record =
        Confirmations::new(human.clone(), acts, issued(previous.as_ref().map(|v| v.issued_at)), device.jwt.clone());
    record.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&record.signed())?);
    put(api, &path(base, &format!("{root}/confirmations")), &record, None).await
}

fn issued(before: Option<chrono::DateTime<chrono::Utc>>) -> chrono::DateTime<chrono::Utc> {
    let now = chrono::Utc::now();
    before.map_or(now, |before| now.max(before + chrono::TimeDelta::nanoseconds(1)))
}

fn id(value: &str) -> String {
    ants_proto::api::encode_query(value)
}

async fn previous<T: serde::de::DeserializeOwned>(api: &HttpApi, base: &str, tail: &str) -> Result<Option<T>> {
    let answer = api.call(request("GET", path(base, tail), None::<()>, None)?).await?;
    if answer.status == 404 {
        return Ok(None);
    }
    if answer.status >= 400 {
        return Err(answer.into_error().into());
    }
    serde_json::from_slice(&answer.body).map(Some).map_err(Into::into)
}

async fn put<T: serde::Serialize>(
    api: &HttpApi,
    tail: &str,
    body: &T,
    revision: Option<&str>,
) -> Result<serde_json::Value> {
    let mut req = request("PUT", tail.into(), Some(body), Some(&uuid::Uuid::now_v7().to_string()))?;
    if let Some(revision) = revision {
        req = req.header("If-Match", revision);
    }
    call(api, req).await
}

async fn trail_start(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    use ants_proto::{TrailAction, TrailOutcome, TrailRequest, TrailSource};
    let words = words(args);
    let target = words.get(1).map(String::as_str);
    let source = if let Some(goal) = value(args, "--goal") {
        TrailSource::Goal(ants_proto::check_goal(&goal).map_err(anyhow::Error::msg)?)
    } else if let Some(file) = value(args, "--file") {
        TrailSource::Script(std::fs::read_to_string(&file).with_context(|| format!("reading {file}"))?)
    } else if let Some(target) = target.filter(|v| v.ends_with(".py")) {
        TrailSource::Script(std::fs::read_to_string(target).with_context(|| format!("reading {target}"))?)
    } else {
        TrailSource::Saved(target.context("give a trail, --file or --goal")?.parse()?)
    };
    let meta = match &source {
        TrailSource::Saved(name) => Some(serde_json::from_value::<SavedTrail>(
            call(api, request("GET", path(base, &format!("trails/{}", id(name.as_str()))), None::<()>, None)?).await?,
        )?),
        TrailSource::Script(script) => Some(serde_json::from_value::<SavedTrail>(
            call(
                api,
                request(
                    "POST",
                    path(base, "trails"),
                    Some(ants_proto::api::TrailScriptRequest { script: script.clone(), name: None }),
                    Some(&uuid::Uuid::now_v7().to_string()),
                )?,
            )
            .await?,
        )?),
        TrailSource::Goal(_) => None,
    };
    let ant = if let Some(ant) = value(args, "--ant") {
        ant.parse()?
    } else {
        let standing: ants_proto::api::AssistantStanding = serde_json::from_value(
            call(api, request("GET", path(base, &format!("assistants/{}", id(human.as_str()))), None::<()>, None)?)
                .await?,
        )?;
        standing.assistant.unwrap_or_else(ants_proto::UserId::messenger)
    };
    let args_value =
        value(args, "--args").map(|v| serde_json::from_str(&v)).transpose()?.unwrap_or(serde_json::Value::Null);
    anyhow::ensure!(serde_json::to_vec(&args_value)?.len() <= ants_proto::MAX_TRAIL_ARGS, "--args is too large");
    let limits = trail_limits(args)?;
    let thread = trail_thread(api, base, args).await?;
    let summary = trail_summary(&source, meta.as_ref(), &ant, &thread, &limits, value(args, "--thread").is_some());
    let json = flag(args, "--json");
    if json {
        eprint!("{summary}");
    } else {
        print!("{summary}");
    }
    if !flag(args, "--yes") {
        let terminal = std::io::stdin().is_terminal() && std::io::stderr().is_terminal();
        if !terminal {
            bail!("no terminal to confirm the run on: --yes starts it without asking");
        }
        eprint!("Start the run? [y/N] ");
        std::io::stderr().flush()?;
        let mut line = String::new();
        std::io::stdin().read_line(&mut line)?;
        if !matches!(line.trim(), "y" | "Y" | "yes") {
            if json {
                bail!("not started");
            }
            println!("not started");
            return Ok(());
        }
    }
    let req = TrailRequest::new(
        ant.clone(),
        human.clone(),
        TrailAction::Start { trail: source, args: args_value, thread: thread.clone(), limits },
    );
    let key = req.id.to_string();
    let result = call(api, request("POST", path(base, "trail-runs"), Some(req), Some(&key))?).await?;
    if let Ok(TrailOutcome::Refused { error }) = serde_json::from_value::<TrailOutcome>(result.clone()) {
        bail!("{error}");
    }
    if json {
        let TrailOutcome::Started { run } = serde_json::from_value(result)? else {
            bail!("conductor did not start the run")
        };
        output(serde_json::json!({ "run": run, "conductor": ant, "thread": thread }))
    } else {
        output(result)
    }
}

fn trail_limits(args: &[String]) -> Result<ants_proto::TrailLimits> {
    let mut limits = ants_proto::TrailLimits::default();
    if let Some(v) = parsed(args, "--steps")? {
        limits.steps = v;
    }
    if let Some(v) = parsed(args, "--at-once")? {
        limits.concurrency = v;
    }
    if let Some(v) = parsed(args, "--turns")? {
        limits.turns = v;
    }
    if let Some(v) = value(args, "--wall") {
        limits.wall_secs = ants_proto::duration::parse(&v).map_err(anyhow::Error::msg)?.as_secs();
    }
    if let Some(v) = parsed(args, "--explore")? {
        limits.explore = v;
    }
    if let Some(v) = value(args, "--autopilot") {
        limits.autopilot = match v.as_str() {
            "on" | "true" => true,
            "off" | "false" => false,
            _ => bail!("--autopilot takes on or off"),
        };
    }
    limits.check()?;
    Ok(limits)
}

fn trail_summary(
    source: &ants_proto::TrailSource,
    meta: Option<&SavedTrail>,
    ant: &UserId,
    thread: &ants_proto::ThreadId,
    limits: &ants_proto::TrailLimits,
    thread_given: bool,
) -> String {
    use std::fmt::Write;
    let mut out = match source {
        ants_proto::TrailSource::Saved(name) => format!("trail {name}, saved for the colony\n"),
        ants_proto::TrailSource::Script(_) => {
            format!("trail {}, from file\n", meta.map_or("", |meta| meta.name.as_str()))
        }
        ants_proto::TrailSource::Goal(goal) => format!("goal: {goal}\n"),
    };
    if let Some(meta) = meta {
        if !meta.description.is_empty() {
            let _ = writeln!(out, "  {}", meta.description);
        }
        if !meta.phases.is_empty() {
            let _ = writeln!(out, "  phases: {}", meta.phases.join(", "));
        }
    }
    if thread_given {
        let _ = writeln!(out, "conductor {ant}, reporting on thread {thread}");
    } else {
        let _ = writeln!(out, "conductor {ant}, reporting on a new thread");
    }
    let _ = write!(
        out,
        "the run may spend at most:\n  steps:      {}, each also counted against the spending caps of the ant answering it\n  at once:    {} steps\n  turns:      {}\n  wall time:  {}, stopped time included\n  compute:    {} per resume of the script\n  explore:    {} moves of its navigator to places no credited edge of the trail map leads to\n  autopilot:  {}, strong edges of the trail map taken at forks without a navigator's turn\n",
        limits.steps,
        limits.concurrency,
        limits.turns,
        ants_proto::duration::format(limits.wall_time()),
        ants_proto::duration::format(limits.compute()),
        limits.explore,
        if limits.autopilot { "on" } else { "off" },
    );
    out
}

pub(crate) fn trail_run_prefix(target: &str) -> bool {
    !target.is_empty() && target.len() <= 36 && target.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
}

pub(crate) async fn trail_read(api: &HttpApi, base: &str, target: &str, start: bool) -> Result<bool> {
    if uuid::Uuid::try_parse(target).is_ok() {
        output(trail_run_detail(api, base, &target.to_ascii_lowercase()).await?)?;
        return Ok(false);
    }
    let lower = target.to_ascii_lowercase();
    if target == lower || !trail_run_prefix(target) {
        let saved = api.call(request("GET", path(base, &format!("trails/{}", id(target))), None::<()>, None)?).await?;
        if saved.status < 400 {
            if start {
                return Ok(true);
            }
            output(serde_json::from_slice::<serde_json::Value>(&saved.body)?)?;
            return Ok(false);
        }
        if saved.status != 404 || !trail_run_prefix(target) {
            return Err(saved.into_error().into());
        }
    }
    let mut cursor = None;
    let mut seen = BTreeSet::new();
    let mut found = Vec::new();
    loop {
        let suffix = cursor.as_deref().map_or_else(String::new, |cursor| format!("?cursor={}", id(cursor)));
        let page: ants_proto::api::Page<ants_proto::TrailRun> = serde_json::from_value(
            call(api, request("GET", path(base, &format!("trail-runs{suffix}")), None::<()>, None)?).await?,
        )?;
        found.extend(page.items.into_iter().filter(|run| run.run.as_str().starts_with(&lower)));
        if let Some(next) = page.next_cursor {
            anyhow::ensure!(seen.insert(next.clone()), "run listing repeated a cursor");
            cursor = Some(next);
        } else {
            break;
        }
    }
    anyhow::ensure!(!found.is_empty(), "no trail or run {target}");
    anyhow::ensure!(found.len() == 1, "run {target} is ambiguous");
    output(trail_run_detail(api, base, found.remove(0).run.as_str()).await?)?;
    Ok(false)
}

async fn trail_run_detail(api: &HttpApi, base: &str, run: &str) -> Result<serde_json::Value> {
    let tail = format!("trail-runs/{}", id(run));
    let mut header = call(api, request("GET", path(base, &tail), None::<()>, None)?).await?;
    let pending = call(api, request("GET", path(base, &format!("{tail}/pending")), None::<()>, None)?).await?;
    let journal = trail_detail_page(api, base, &format!("{tail}/journal")).await?;
    let children = trail_detail_page(api, base, &format!("{tail}/children")).await?;
    let object = header.as_object_mut().context("trail run is not an object")?;
    for (name, value) in [
        ("pending", pending.get("pending").cloned()),
        ("queued", pending.get("queued").cloned()),
        ("journal", Some(journal)),
        ("children", (!children.as_array().is_some_and(Vec::is_empty)).then_some(children)),
    ] {
        if let Some(value) = value {
            object.insert(name.to_owned(), value);
        }
    }
    Ok(header)
}

async fn trail_detail_page(api: &HttpApi, base: &str, tail: &str) -> Result<serde_json::Value> {
    let mut cursor = None;
    let mut seen = BTreeSet::new();
    let mut items = Vec::new();
    loop {
        let suffix = cursor.as_deref().map_or_else(String::new, |cursor| format!("?cursor={}", id(cursor)));
        let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
            call(api, request("GET", path(base, &format!("{tail}{suffix}")), None::<()>, None)?).await?,
        )?;
        items.extend(page.items);
        if let Some(next) = page.next_cursor {
            anyhow::ensure!(seen.insert(next.clone()), "trail detail repeated a cursor");
            cursor = Some(next);
        } else {
            break;
        }
    }
    Ok(serde_json::Value::Array(items))
}

async fn trail_thread(api: &HttpApi, base: &str, args: &[String]) -> Result<ants_proto::ThreadId> {
    let Some(selected) = value(args, "--thread") else {
        return Ok(ants_proto::ThreadId::generate());
    };
    if let Ok(thread) = selected.parse() {
        return Ok(thread);
    }
    let mut cursor = None;
    let mut seen = BTreeSet::new();
    let mut found = Vec::new();
    loop {
        let suffix = cursor.as_deref().map_or_else(String::new, |v| format!("&cursor={}", id(v)));
        let page: ants_proto::api::Page<ants_proto::api::ThreadListItem> = serde_json::from_value(
            call(api, request("GET", format!("{}?limit=1000{suffix}", path(base, "threads")), None::<()>, None)?)
                .await?,
        )?;
        if selected == "last" {
            found = page.items.into_iter().map(|v| v.thread_id).take(1).collect();
            break;
        }
        found.extend(
            page.items.into_iter().filter(|v| v.thread_id.as_str().starts_with(&selected)).map(|v| v.thread_id),
        );
        if let Some(next) = page.next_cursor {
            anyhow::ensure!(seen.insert(next.clone()), "thread listing repeated a cursor");
            cursor = Some(next);
        } else {
            break;
        }
    }
    anyhow::ensure!(found.len() == 1, "thread {selected} is missing or ambiguous");
    Ok(found.remove(0))
}

pub(crate) async fn trail(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let op = words.first().context("give a trail operation")?;
    let target = words.get(1).map(String::as_str);
    match op.as_str() {
        "save" => return trail_save(api, base, human, args).await,
        "rm" => {
            let name = target.context("give a trail")?;
            let key = uuid::Uuid::now_v7().to_string();
            output(
                call(api, request("DELETE", path(base, &format!("trails/{}", id(name))), None::<()>, Some(&key))?)
                    .await?,
            )
        }
        "ratings" => output(
            call(
                api,
                request(
                    "GET",
                    path(base, &format!("trails/{}/ratings", id(target.context("give a trail")?))),
                    None::<()>,
                    None,
                )?,
            )
            .await?,
        ),
        "rate" | "credit" => return trail_outcome(api, base, human, args).await,
        "run" | "start" => return trail_start(api, base, human, args).await,
        "map" => return trail_map(api, base, args).await,
        "place" => {
            let sub = target.context("give retire or restore")?;
            let place = value(args, "--place").or_else(|| words.get(2).cloned()).context("give a place")?;
            let body = ants_proto::api::TrailMapPlaceActionRequest { retired: None, why: value(args, "--why") };
            let key = uuid::Uuid::now_v7().to_string();
            output(
                call(
                    api,
                    request(
                        "POST",
                        path(base, &format!("trail-map/places/{}/{sub}", id(&place))),
                        Some(body),
                        Some(&key),
                    )?,
                )
                .await?,
            )
        }
        "tips" => {
            let name = target.context("give a trail")?;
            let tip = value(args, "--retire").or_else(|| value(args, "--tip")).context("give --retire ID")?;
            let writer = parsed(args, "--writer")?;
            let key = uuid::Uuid::now_v7().to_string();
            output(
                call(
                    api,
                    request(
                        "POST",
                        path(base, &format!("trails/{}/tips/{}/retire", id(name), id(&tip))),
                        Some(ants_proto::api::TipRetireRequest { writer }),
                        Some(&key),
                    )?,
                )
                .await?,
            )
        }
        _ => bail!("unsupported trail operation {op}"),
    }
}

async fn trail_outcome(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    use ants_proto::{TrailAction, TrailRequest};
    let words = words(args);
    let op = words.first().context("give rate or credit")?;
    let run: ants_proto::RunId = words.get(1).context("give a run")?.parse()?;
    let outcome =
        value(args, "--outcome").or_else(|| words.get(2).cloned()).context("give worked, partly or failed")?.parse()?;
    if op == "rate" {
        let task = value(args, "--task").unwrap_or_else(|| "CLI trail rating".into());
        let why = value(args, "--why").context("give --why")?;
        let body = ants_proto::api::TrailRateRequest { id: uuid::Uuid::now_v7(), outcome, task, why };
        let key = body.id.to_string();
        return output(
            call(
                api,
                request("POST", path(base, &format!("trail-runs/{}/rate", id(run.as_str()))), Some(body), Some(&key))?,
            )
            .await?,
        );
    }
    let record: ants_proto::TrailRun = serde_json::from_value(
        call(api, request("GET", path(base, &format!("trail-runs/{}", id(run.as_str()))), None::<()>, None)?).await?,
    )?;
    let req = TrailRequest::new(
        record.conductor,
        human.clone(),
        TrailAction::Credit { run: run.clone(), outcome, why: value(args, "--why") },
    );
    let key = req.id.to_string();
    output(
        call(
            api,
            request("POST", path(base, &format!("trail-runs/{}/credit", id(run.as_str()))), Some(req), Some(&key))?,
        )
        .await?,
    )
}

async fn trail_save(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let file = value(args, "--file").or_else(|| words.get(1).cloned()).context("give a script file")?;
    let script = std::fs::read_to_string(&file).with_context(|| format!("reading {file}"))?;
    let input = ants_proto::api::TrailScriptRequest { script, name: parsed(args, "--name")? };
    let trail: SavedTrail = serde_json::from_value(
        call(api, request("POST", path(base, "trails"), Some(input), Some(&uuid::Uuid::now_v7().to_string()))?).await?,
    )?;
    let read =
        api.call(request("GET", path(base, &format!("trails/{}", id(trail.name.as_str()))), None::<()>, None)?).await?;
    let last = if read.status == 404 {
        None
    } else if read.status >= 400 {
        return Err(read.into_error().into());
    } else {
        Some(read.header_value("etag").context("trail response has no ETag")?.trim_matches('"').parse()?)
    };
    let req = SaveTrailRequest::new(human.clone(), TrailChange::Save { trail: trail.clone(), last });
    let key = req.id.to_string();
    let result =
        call(api, request("PUT", path(base, &format!("trails/{}", id(trail.name.as_str()))), Some(req), Some(&key))?)
            .await?;
    let reply: ants_proto::SaveTrailReply = serde_json::from_value(result.clone())?;
    if let ants_proto::SaveTrailOutcome::Refused { why } = reply.outcome {
        bail!("{why}");
    }
    if reply.outcome == ants_proto::SaveTrailOutcome::Changed {
        bail!("trail {} changed; read it again", trail.name);
    }
    output(result)
}

async fn trail_map(api: &HttpApi, base: &str, args: &[String]) -> Result<()> {
    let words = words(args);
    let sub = words.get(1).map(String::as_str);
    let mut tail = "trail-map".to_owned();
    if let Some(sub) = sub.filter(|v| matches!(*v, "pin" | "ban" | "unpin")) {
        let explicit = value(args, "--edge");
        let (from, to, edge) = if explicit.is_some() {
            (value(args, "--from"), value(args, "--to"), explicit)
        } else if let Some(to) = words.get(3) {
            anyhow::ensure!(
                value(args, "--from").is_none() && value(args, "--to").is_none(),
                "give FROM TO or --from/--to, not both"
            );
            (words.get(2).cloned(), Some(to.clone()), None)
        } else if let Some(selector) = words.get(2) {
            anyhow::ensure!(
                value(args, "--from").is_none() && value(args, "--to").is_none(),
                "give an edge ID or --from/--to, not both"
            );
            (None, None, Some(selector.clone()))
        } else {
            (value(args, "--from"), value(args, "--to"), None)
        };
        let mark = if sub == "pin" {
            Some(ants_proto::EdgeMark::Pinned)
        } else if sub == "ban" {
            Some(ants_proto::EdgeMark::Banned)
        } else {
            None
        };
        let body = ants_proto::api::TrailMapMarkRequest {
            edge: None,
            from: from.map(ants_proto::api::TrailMapSelector::Name),
            to: to.map(ants_proto::api::TrailMapSelector::Name),
            outcome: value(args, "--outcome"),
            mark,
            why: value(args, "--why"),
        };
        if let Some(edge) = edge {
            tail = format!("trail-map/edges/{}/{sub}", id(&edge));
        } else if body.to.is_some() {
            tail = format!("trail-map/edges/new/{sub}");
        } else {
            tail = "trail-map/edges".into();
        }
        let key = uuid::Uuid::now_v7().to_string();
        return output(call(api, request("POST", path(base, &tail), Some(body), Some(&key))?).await?);
    }
    let mut query = Vec::new();
    if let Some(place) = sub {
        anyhow::ensure!(value(args, "--place").is_none(), "give PLACE or --place, not both");
        query.push(format!("place={}", id(place)));
    }
    for name in ["--from", "--place", "--outcome", "--limit", "--cursor"] {
        if let Some(v) = value(args, name) {
            query.push(format!("{}={}", &name[2..], id(&v)));
        }
    }
    if !query.is_empty() {
        tail.push('?');
        tail.push_str(&query.join("&"));
    }
    let mut result = call(api, request("GET", path(base, &tail), None::<()>, None)?).await?;
    let selected = sub.map(str::to_owned).or_else(|| value(args, "--place")).or_else(|| value(args, "--from"));
    if let Some(place) = selected.filter(|place| place != "start") {
        let place: ants_proto::Place = place.parse().map_err(anyhow::Error::msg)?;
        let place = id(&place.to_string());
        let detail = match value(args, "--outcome") {
            Some(outcome) => format!("trail-map/places/{place}?outcome={}", id(&outcome)),
            None => format!("trail-map/places/{place}"),
        };
        if let Some(place) =
            ants_client::api::http_json(api, request("GET", path(base, &detail), None::<()>, None)?).await?
            && let Some(object) = result.as_object_mut()
        {
            for name in ["place", "description", "tips", "proposals"] {
                if let Some(value) = place.get(name) {
                    object.insert(name.to_owned(), value.clone());
                }
            }
        }
    }
    output(result)
}
