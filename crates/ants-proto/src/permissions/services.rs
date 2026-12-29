//! What the credentials of the team's services allow: the channel manager's ([`Permissions::for_channel_manager`]),
//! and those `ants enroll`, `ants signer`, `ants auth revoke` and `ants auth push` issue themselves from the account
//! key.

use super::{Permissions, ack_subject, kv_stream, ordered_consumer_subjects};
use crate::{
    ATTEMPTS_BUCKET, BOARDS_BUCKET, CHANNELS_BUCKET, COLONY_BUCKET, DEVICES_BUCKET, ENROLL_INBOX, FILES_STREAM,
    HUMANS_BUCKET, IDENTITIES_BUCKET, INTAKE_STREAM, KEEPER_INBOX, LINKS_BUCKET, PRESENCE_BUCKET, REACTIONS_BUCKET,
    STREAM, TASK_QUEUE_BUCKET, TASKS_BUCKET, TEAM_DIRECTORY_KEY, TEAMS_BUCKET, THREADS_BUCKET, TRAIL_RUNS_BUCKET,
    TRAILS_BUCKET, UserId, chan_consumer, done_reader, inbox_consumer, inbox_prefix, subject,
};
#[cfg(doc)]
use crate::{
    AntRequest, MACHINES_BUCKET, ReactionsRequest, SaveTrailRequest, TaskRequest, TeamAdminRequest,
    channel_manager_serving_key, keeper_serving_key,
};

pub const FORGE_EVENTS: &str = "ants.forge.>";
pub const FORGE_STREAM: &str = "ANTS_FORGE";
pub const FORGE_CURSORS_BUCKET: &str = "ants_forge_cursors";
/// KV bucket of the forge's state, which the forge alone writes ([`Permissions::for_forge`]): per-key puts, and per-key
/// purges (`KV-Operation: PURGE` with `Nats-Rollup: sub` on the key's subject, so the stream allows rollups and no
/// right to purge the whole stream is ever given), some with a per-message TTL. `ants keeper` reads it, by direct gets
/// and an ordered consumer, for the tasks it keeps ([`Permissions::for_task_keeper`]). Ants write and read none of it.
pub const FORGE_STATE_BUCKET: &str = "ants_forge_state";
pub const FORGE_CONSUMER: &str = "forge-task-notices";
pub const FORGE_INBOX: &str = "_INBOX.forge.service";
pub const FORGE_REVOCATIONS: &str = "anthub-revocations";

impl Permissions {
    /// The HTTP service's internal bus rights: it publishes as each authenticated sender and reads the colony's
    /// stores. The service is trusted to apply the API policy before acting on these subjects.
    pub fn for_server() -> Self {
        let mut permissions = Self {
            publish: vec![
                "ants.>".to_owned(),
                "$KV.>".to_owned(),
                "$JS.API.STREAM.INFO.*".to_owned(),
                format!("$JS.API.STREAM.CREATE.{}", kv_stream(DEVICES_BUCKET)),
                format!("$JS.API.STREAM.UPDATE.{}", kv_stream(DEVICES_BUCKET)),
                "$JS.API.DIRECT.GET.>".to_owned(),
                "$JS.API.CONSUMER.>".to_owned(),
                "$JS.API.STREAM.MSG.GET.ANTS".to_owned(),
                "$JS.API.STREAM.MSG.DELETE.ANTS".to_owned(),
                "$O.ants_files.>".to_owned(),
                "$JS.ACK.>".to_owned(),
                "$JS.FC.>".to_owned(),
            ],
            subscribe: vec!["ants.>".to_owned(), "_INBOX.server.>".to_owned(), "_INBOX.>".to_owned()],
        };
        for right in Self::for_task_keeper().publish {
            if !permissions.publish.contains(&right) {
                permissions.publish.push(right);
            }
        }
        for right in Self::for_task_keeper().subscribe {
            if !permissions.subscribe.contains(&right) {
                permissions.subscribe.push(right);
            }
        }
        permissions
    }

    /// What `ants auth user --forge` allows: publish forge events, read boards, tasks and identities, and read and
    /// watch device revocations without reading other records of the devices bucket; and, on [`FORGE_STATE_BUCKET`],
    /// which only the forge writes: putting, deleting and purging any key (`$KV.ants_forge_state.>`, a purge being a
    /// message with `KV-Operation: PURGE` and `Nats-Rollup: sub` on the key's subject, so no right to purge the whole
    /// stream, `$JS.API.STREAM.PURGE`, is given), reading an entry by a direct get, looking the stream up, and listing
    /// and watching keys through ordered consumers.
    pub fn for_forge() -> Self {
        let devices = kv_stream(DEVICES_BUCKET);
        let revoked = subject::revoked_devices();
        let mut publish = vec![
            FORGE_EVENTS.to_owned(),
            format!("$JS.API.DIRECT.GET.{devices}.{revoked}"),
            format!("$JS.API.CONSUMER.CREATE.{devices}.{FORGE_REVOCATIONS}.{revoked}"),
            format!("$JS.API.CONSUMER.INFO.{devices}.{FORGE_REVOCATIONS}"),
            format!("$JS.API.CONSUMER.DELETE.{devices}.{FORGE_REVOCATIONS}"),
            format!("$JS.API.CONSUMER.MSG.NEXT.{devices}.{FORGE_REVOCATIONS}"),
        ];
        for bucket in [BOARDS_BUCKET, TASKS_BUCKET, TASK_QUEUE_BUCKET, IDENTITIES_BUCKET] {
            let stream = kv_stream(bucket);
            publish.extend([
                format!("$JS.API.STREAM.INFO.{stream}"),
                format!("$JS.API.DIRECT.GET.{stream}"),
                format!("$JS.API.DIRECT.GET.{stream}.>"),
            ]);
        }
        let state = kv_stream(FORGE_STATE_BUCKET);
        publish.extend([
            subject::kv_all(FORGE_STATE_BUCKET),
            format!("$JS.API.DIRECT.GET.{state}.>"),
            format!("$JS.API.STREAM.INFO.{state}"),
        ]);
        publish.extend(ordered_consumer_subjects(&state));
        Self { publish, subscribe: vec![format!("{FORGE_INBOX}.>")] }
    }

    /// What the credentials of the channel manager (`ants channel serve`) allow: hearing every channel management
    /// request, reading the colony and the humans, the assistants' records and the revocations (to check what an
    /// assistant asks for its human), the tasks, the boards and the teams (to check an ant's request to join the
    /// channel of a task's board), reading and writing the channels bucket, posting in any channel
    /// as [`UserId::channel_manager`], and putting the version it runs ([`channel_manager_serving_key`]). Its JWT also
    /// lets it answer each request it hears once, on the request's reply subject, so it needs no right to publish on
    /// any ant's reply inboxes. It asks for its own renewal ([`subject::renew`]) and hears the answer.
    pub fn for_channel_manager() -> Self {
        let user = UserId::channel_manager();
        let (colony, channels, humans) =
            (kv_stream(COLONY_BUCKET), kv_stream(CHANNELS_BUCKET), kv_stream(HUMANS_BUCKET));
        let mut publish = vec![
            subject::chan_from(&user),
            subject::kv_all(CHANNELS_BUCKET),
            subject::channel_manager_serving(),
            // Finding JetStream on connecting, as an ant does, without the stream's info.
            format!("$JS.API.CONSUMER.INFO.{STREAM}.{}", inbox_consumer(&user)),
        ];
        for stream in [&colony, &channels, &humans] {
            publish.extend([format!("$JS.API.STREAM.INFO.{stream}"), format!("$JS.API.DIRECT.GET.{stream}.>")]);
            publish.extend(ordered_consumer_subjects(stream));
        }
        // Get of the assistants' records and of the revocations, to check a request an assistant makes for its human.
        let devices = kv_stream(DEVICES_BUCKET);
        publish.extend([
            format!("$JS.API.DIRECT.GET.{devices}.{}", subject::assistant_records()),
            format!("$JS.API.DIRECT.GET.{devices}.{}", subject::revoked_devices()),
        ]);
        // Direct gets naming no subject, as the task keeper reads them, to check a join for a task.
        for bucket in [TASKS_BUCKET, BOARDS_BUCKET, TEAMS_BUCKET] {
            publish.push(format!("$JS.API.DIRECT.GET.{}", kv_stream(bucket)));
        }
        publish.push(subject::renew(user.as_str()));
        let subscribe = vec![
            subject::ALL_CHANADM.to_owned(),
            format!("{}.>", inbox_prefix(&user)),
            subject::renew_reply(user.as_str()),
        ];
        Self { publish, subscribe }
    }

    /// What `ants enroll` and `ants signer` allow themselves on the machine holding the account key: hearing every
    /// enrollment, renewal and ant request ([`AntRequest`]) and answering it, asking the humans about an ant request
    /// as an approval request of its manager and reading their decision, and admitting an ant new to a leaf node into
    /// the hub's stream, links bucket and attachments' store from the leaf's outbox, as `ants leaf outbox` does, with
    /// the replies of its JetStream requests under [`ENROLL_INBOX`].
    pub fn for_enroll_approver() -> Self {
        let links = kv_stream(LINKS_BUCKET);
        Self {
            publish: vec![
                subject::ALL_ENROLL_REPLIES.to_owned(),
                subject::ALL_RENEW_REPLIES.to_owned(),
                subject::ALL_ANT_REPLIES.to_owned(),
                // A manager's ant request outside the templates' policy goes to the humans as an approval request
                // of the manager's, whose decision it reads back as the ant would.
                subject::ALL_APPROVAL_REQUESTS.to_owned(),
                format!("$JS.API.DIRECT.GET.{STREAM}.{}", subject::ALL_APPROVAL_DECISIONS),
                format!("$JS.API.STREAM.INFO.{INTAKE_STREAM}"),
                format!("$JS.API.STREAM.INFO.{STREAM}"),
                format!("$JS.API.STREAM.UPDATE.{STREAM}"),
                format!("$JS.API.STREAM.INFO.{links}"),
                format!("$JS.API.STREAM.UPDATE.{links}"),
                format!("$JS.API.STREAM.INFO.{FILES_STREAM}"),
                format!("$JS.API.STREAM.UPDATE.{FILES_STREAM}"),
            ],
            subscribe: vec![
                subject::ALL_ENROLL_REQUESTS.to_owned(),
                subject::ALL_RENEW_REQUESTS.to_owned(),
                subject::ALL_ANT_REQUESTS.to_owned(),
                format!("{ENROLL_INBOX}.>"),
            ],
        }
    }

    /// What the credentials of the keeper (`ants keeper`, [`UserId::keeper`]) allow: renewing themselves
    /// ([`subject::renew`]), putting the version it runs ([`keeper_serving_key`]), finding JetStream on connecting, as an
    /// ant does, without the stream's info, and everything the four services it runs need
    /// ([`Permissions::for_reactions_responder`], [`Permissions::for_trail_keeper`], [`Permissions::for_team_keeper`],
    /// [`Permissions::for_task_keeper`]) with the replies of its JetStream requests under [`KEEPER_INBOX`]. With
    /// `hub_buckets` it also keeps the buckets held in memory ([`Permissions::for_bucket_keeper`]), which only a keeper
    /// connected to the hub does: a keeper behind a leaf node's uplink asks for none. It reads only revocations of
    /// the devices bucket, with no enrollment, registration or ant request right, no update of the ants, links and
    /// files streams and not the account holder's.
    pub fn for_keeper(hub_buckets: bool) -> Self {
        let user = UserId::keeper();
        let mut permissions = Self {
            publish: vec![
                subject::renew(user.as_str()),
                subject::keeper_serving(),
                format!("$JS.API.CONSUMER.INFO.{STREAM}.{}", inbox_consumer(&user)),
            ],
            subscribe: vec![subject::renew_reply(user.as_str())],
        };
        let mut services = vec![
            Self::for_reactions_responder(),
            Self::for_trail_keeper(),
            Self::for_team_keeper(),
            Self::for_task_keeper(),
        ];
        if hub_buckets {
            services.push(Self::for_bucket_keeper());
        }
        for more in services {
            permissions.publish.extend(more.publish);
            permissions.subscribe.extend(more.subscribe);
        }
        for all in [&mut permissions.publish, &mut permissions.subscribe] {
            let mut seen = std::collections::HashSet::new();
            all.retain(|s| seen.insert(s.clone()));
        }
        permissions
    }

    /// What the keeper (`ants keeper`) allows itself, to answer ants' reactions
    /// requests ([`ReactionsRequest`]): hearing every request for the reactions to a message
    /// ([`subject::ALL_REACTIONS_REQUESTS`]) and to change an ant's own ([`subject::ALL_REACT_REQUESTS`]); reading the
    /// stream back by batched direct gets, from its info, to find whether the asking ant reads the message; reading
    /// every reaction, singly and through ordered consumers; putting and deleting any user's reaction, which only it
    /// does for an ant, once it found the ant reads the message; and answering on the ant's own
    /// [`subject::reactions_reply`]. The replies of its JetStream requests come under [`KEEPER_INBOX`].
    pub fn for_reactions_responder() -> Self {
        let reactions = kv_stream(REACTIONS_BUCKET);
        let mut publish = vec![
            format!("$JS.API.STREAM.INFO.{STREAM}"),
            format!("$JS.API.DIRECT.GET.{STREAM}"),
            format!("$JS.API.DIRECT.GET.{reactions}.>"),
            subject::kv_all(REACTIONS_BUCKET),
            subject::ALL_REACTIONS_REPLIES.to_owned(),
        ];
        publish.extend(ordered_consumer_subjects(&reactions));
        Self {
            publish,
            subscribe: vec![
                subject::ALL_REACTIONS_REQUESTS.to_owned(),
                subject::ALL_REACT_REQUESTS.to_owned(),
                format!("{KEEPER_INBOX}.>"),
            ],
        }
    }

    /// What the keeper (`ants keeper`) allows itself, to save and remove trails for
    /// ants ([`SaveTrailRequest`]): hearing every such request ([`subject::ALL_SAVE_TRAIL_REQUESTS`]); reading the saved
    /// trails by direct gets naming no subject, as every user does; reading the trail runs the same way, as humans do,
    /// to check that a run an ant names as a trail's source is its own; putting and deleting any saved trail, which only
    /// it does for an ant, once it found the trail absent or saved by the ant; and answering on the ant's own
    /// [`subject::save_trail_reply`]. The replies of its JetStream requests come under [`KEEPER_INBOX`].
    pub fn for_trail_keeper() -> Self {
        Self {
            publish: vec![
                format!("$JS.API.DIRECT.GET.{}", kv_stream(TRAILS_BUCKET)),
                format!("$JS.API.DIRECT.GET.{}", kv_stream(TRAIL_RUNS_BUCKET)),
                subject::kv(TRAILS_BUCKET, "*"),
                subject::ALL_SAVE_TRAIL_REPLIES.to_owned(),
            ],
            subscribe: vec![subject::ALL_SAVE_TRAIL_REQUESTS.to_owned(), format!("{KEEPER_INBOX}.>")],
        }
    }

    /// What the keeper (`ants keeper`) allows itself, to change teams for the ants that
    /// manage them ([`TeamAdminRequest`]): hearing every such request ([`subject::ALL_TEAMADM_REQUESTS`]); reading the
    /// team directory and the ants' identity records by direct gets naming no subject, as every ant does, to check
    /// that an ant added is one, and the humans' entries ([`HUMANS_BUCKET`]) by direct gets naming their key, to check
    /// that a team created takes the name of neither an ant nor a human; putting the directory, which only it does for an ant, once it found the ant manages the team and the
    /// change keeps the forest; and answering on the ant's own [`subject::teamadm_reply`]. The replies of its JetStream
    /// requests come under [`KEEPER_INBOX`].
    pub fn for_team_keeper() -> Self {
        Self {
            publish: vec![
                format!("$JS.API.DIRECT.GET.{}", kv_stream(TEAMS_BUCKET)),
                format!("$JS.API.DIRECT.GET.{}", kv_stream(IDENTITIES_BUCKET)),
                subject::kv_get(HUMANS_BUCKET, "*"),
                subject::kv(TEAMS_BUCKET, TEAM_DIRECTORY_KEY),
                subject::ALL_TEAMADM_REPLIES.to_owned(),
            ],
            subscribe: vec![subject::ALL_TEAMADM_REQUESTS.to_owned(), format!("{KEEPER_INBOX}.>")],
        }
    }

    /// What the keeper (`ants keeper`) allows itself, to keep the task log for ants and
    /// humans ([`TaskRequest`]): hearing every such request, an ant's ([`subject::ALL_TASKADM_REQUESTS`]), a
    /// human's ([`subject::ALL_HUMAN_TASKADM_REQUESTS`]) and a webhook's creating a task
    /// ([`subject::ALL_WEBHOOK_TASKADM_REQUESTS`]); hearing the reads of the milestones of an ant, a human and a web
    /// device ([`subject::ALL_TASKREAD_REQUESTS`], [`subject::ALL_HUMAN_TASKREAD_REQUESTS`],
    /// [`subject::ALL_WEB_TASKREAD_REQUESTS`]) and answering each on its own reply subjects, which never overlap; reading the task log, the boards, the queue, the team
    /// directory and the ants' identity records by direct gets naming no subject, as every user does, the colony
    /// entries of potential reviewers by exact key, the log's
    /// stream info, which lists its keys, to start its view from the last record of each, and the humans' entries by
    /// direct gets naming their key, to check who may make a change and that an assignee is an ant, a team
    /// or a human; reading device revocations to verify admin proofs, never writing them; putting the records of the
    /// task log and the queue's entries, which only it does, once it checked
    /// the change; reading exact separate loss and Gone keys of attempts before committing an interruption; reading
    /// [`FORGE_STATE_BUCKET`] by direct gets (batched ones naming no subject too), looking its stream up and watching it through
    /// ordered consumers, writing none of it; and answering on the asker's own [`subject::taskadm_reply`]. The replies of its JetStream requests
    /// come under [`KEEPER_INBOX`].
    pub fn for_task_keeper() -> Self {
        let cursors = kv_stream(FORGE_CURSORS_BUCKET);
        let state = kv_stream(FORGE_STATE_BUCKET);
        let notices = subject::inbox_from(&UserId::keeper());
        let mut permissions = Self {
            publish: vec![
                format!("$JS.API.DIRECT.GET.{}", kv_stream(TASKS_BUCKET)),
                format!("$JS.API.STREAM.INFO.{}", kv_stream(TASKS_BUCKET)),
                format!("$JS.API.DIRECT.GET.{}", kv_stream(BOARDS_BUCKET)),
                format!("$JS.API.DIRECT.GET.{}", kv_stream(TASK_QUEUE_BUCKET)),
                format!("$JS.API.DIRECT.GET.{}", kv_stream(TEAMS_BUCKET)),
                format!("$JS.API.DIRECT.GET.{}", kv_stream(IDENTITIES_BUCKET)),
                subject::kv_get(COLONY_BUCKET, "*"),
                format!("$JS.API.DIRECT.GET.{}.{}", kv_stream(DEVICES_BUCKET), subject::revoked_devices()),
                subject::kv_get(HUMANS_BUCKET, "*"),
                subject::kv_get(ATTEMPTS_BUCKET, "*.stopping.lost.*"),
                subject::kv_get(ATTEMPTS_BUCKET, "*.stopping.gone.*"),
                subject::kv_get(ATTEMPTS_BUCKET, "*.stopping"),
                subject::kv_all(TASKS_BUCKET),
                subject::kv_all(TASK_QUEUE_BUCKET),
                subject::ALL_TASKADM_REPLIES.to_owned(),
                subject::ALL_TASKREAD_REPLIES.to_owned(),
                subject::ALL_WEB_TASKREAD_REPLIES.to_owned(),
                subject::ALL_HUMAN_TASKREAD_REPLIES.to_owned(),
                format!("$JS.API.CONSUMER.INFO.{FORGE_STREAM}.{FORGE_CONSUMER}"),
                format!("$JS.API.CONSUMER.CREATE.{FORGE_STREAM}.{FORGE_CONSUMER}.{FORGE_EVENTS}"),
                format!("$JS.API.CONSUMER.MSG.NEXT.{FORGE_STREAM}.{FORGE_CONSUMER}"),
                ack_subject(FORGE_STREAM, FORGE_CONSUMER),
                format!("$JS.API.DIRECT.GET.{cursors}"),
                format!("$JS.API.DIRECT.GET.{cursors}.>"),
                subject::kv_all(FORGE_CURSORS_BUCKET),
                format!("$JS.API.DIRECT.GET.{STREAM}.{notices}"),
                notices,
                format!("$JS.API.STREAM.INFO.{state}"),
                format!("$JS.API.STREAM.INFO.{}", kv_stream(BOARDS_BUCKET)),
                format!("$JS.API.DIRECT.GET.{state}"),
                format!("$JS.API.DIRECT.GET.{state}.>"),
            ],
            subscribe: vec![
                subject::ALL_TASKADM_REQUESTS.to_owned(),
                subject::ALL_HUMAN_TASKADM_REQUESTS.to_owned(),
                subject::ALL_WEBHOOK_TASKADM_REQUESTS.to_owned(),
                subject::ALL_TASKREAD_REQUESTS.to_owned(),
                subject::ALL_HUMAN_TASKREAD_REQUESTS.to_owned(),
                subject::ALL_WEB_TASKREAD_REQUESTS.to_owned(),
                format!("{KEEPER_INBOX}.>"),
            ],
        };
        permissions.publish.extend(ordered_consumer_subjects(&state));
        permissions.publish.extend(ordered_consumer_subjects(&kv_stream(BOARDS_BUCKET)));
        permissions
    }

    /// What the short-lived credentials `ants auth revoke` and `ants auth push` issue themselves from the account key
    /// allow, to say in [`DEVICES_BUCKET`] (which `ants init` creates) which keys of humans' credentials are revoked:
    /// reading its entries, which every human reads too, and putting the revocation records
    /// ([`subject::revoked_devices`]) and nothing else of it, with the replies of its JetStream requests under
    /// [`ENROLL_INBOX`]. No other credentials put a revocation record. They also delete the identity record and shared
    /// settings of an ant revoked whole ([`IDENTITIES_BUCKET`]), first reading the identity record and preserving its
    /// growth by sense id, and clear [`crate::AntIdentity::heard`] of one retired.
    pub fn for_device_revoker() -> Self {
        let devices = kv_stream(DEVICES_BUCKET);
        let revoked = subject::revoked_devices();
        let identities = kv_stream(IDENTITIES_BUCKET);
        let records = subject::kv(IDENTITIES_BUCKET, "*");
        let growth = subject::all_revoked_growth();
        Self {
            publish: vec![
                "$JS.API.INFO".to_owned(),
                format!("$JS.API.STREAM.INFO.{devices}"),
                format!("$JS.API.DIRECT.GET.{devices}.{}", subject::kv(DEVICES_BUCKET, "*.*")),
                revoked,
                format!("$JS.API.DIRECT.GET.{identities}.{records}"),
                format!("$JS.API.DIRECT.GET.{identities}.{growth}"),
                records,
                growth,
                subject::all_shared_settings(),
            ],
            subscribe: vec![format!("{ENROLL_INBOX}.>")],
        }
    }

    /// What the short-lived credentials `ants auth revoke` and `ants auth push` issue themselves from the account key
    /// allow, once [`Permissions::for_device_revoker`] read that the device entries `entries` (`<human>.<device>`, as
    /// [`crate::device_entry_key`] makes them) of [`DEVICES_BUCKET`] still hold the user JWTs of revoked keys: deleting
    /// those entries and no other, with the replies of its JetStream requests under [`ENROLL_INBOX`].
    pub fn for_device_entry_remover(entries: &[String]) -> Self {
        let mut publish = vec!["$JS.API.INFO".to_owned(), format!("$JS.API.STREAM.INFO.{}", kv_stream(DEVICES_BUCKET))];
        publish.extend(entries.iter().map(|entry| subject::kv(DEVICES_BUCKET, entry)));
        Self { publish, subscribe: vec![format!("{ENROLL_INBOX}.>")] }
    }

    /// What the short-lived credentials `ants auth revoke` and the membership sweep issue themselves from the account
    /// key allow for a human revoked whole: deleting its entry in [`HUMANS_BUCKET`], which marks it gone, and the
    /// records under its name, its assistant grant, pre-allow rules and confirmations, which no one else writes; with
    /// the replies of its JetStream requests under [`ENROLL_INBOX`].
    pub fn for_human_offboarder(human: &UserId) -> Self {
        Self {
            publish: vec![subject::kv(HUMANS_BUCKET, human), subject::kv(HUMANS_BUCKET, format_args!("{human}.>"))],
            subscribe: vec![format!("{ENROLL_INBOX}.>")],
        }
    }

    /// What retirement cleanup allows on the hub: checking one ant's colony entry and deleting only its channel
    /// and done consumers, never its inbox consumer; for the trail runs it conducted that no daemon ends any more,
    /// reading the runs, writing its own keys of them and telling each run's owner on its thread, as the ant; and
    /// taking it out of the channels, reading and writing their entries and announcing each change in the channel as
    /// the channel manager.
    pub fn for_retired_consumers(ant: &UserId) -> Self {
        let threads = kv_stream(THREADS_BUCKET);
        Self {
            publish: vec![
                subject::kv_get(COLONY_BUCKET, ant),
                format!("$JS.API.CONSUMER.DELETE.{STREAM}.{}", chan_consumer(ant)),
                format!("$JS.API.CONSUMER.DELETE.{threads}.{}", done_reader(ant)),
                subject::kv_get(TRAIL_RUNS_BUCKET, format_args!("{ant}.*")),
                subject::trail_runs(ant),
                subject::inbox_from(ant),
                format!("$JS.API.DIRECT.GET.{}", kv_stream(CHANNELS_BUCKET)),
                subject::kv_all(CHANNELS_BUCKET),
                subject::chan_from(&UserId::channel_manager()),
            ],
            subscribe: vec![format!("{ENROLL_INBOX}.>")],
        }
    }

    /// What `ants signer` also allows itself, on the machine holding the account key, to say where that key is: putting
    /// the [`AccountHolder`](crate::AccountHolder) record in [`MACHINES_BUCKET`] ([`subject::account_holder`]), no
    /// other key of the bucket, with the replies of its JetStream requests under [`ENROLL_INBOX`], as those of
    /// [`Permissions::for_enroll_approver`], with which it is issued.
    pub fn for_account_holder() -> Self {
        Self { publish: vec![subject::account_holder()], subscribe: vec![format!("{ENROLL_INBOX}.>")] }
    }

    /// What the keeper (`ants keeper`) allows itself on the hub, to keep the buckets held in memory ([`COLONY_BUCKET`],
    /// [`PRESENCE_BUCKET`]), which a restart of nats-server drops and whose writers, ants and web pages, may create no
    /// stream: creating them as `ants init` does, which denies the rollups of one a KV client created, after looking up
    /// the account's JetStream limits, by an update. `ants auth keeper` issues them from the account
    /// key, within [`Permissions::for_keeper`] with `hub_buckets`, so they trust no more than the key's holder. Leaf
    /// uplinks never carry these.
    pub fn for_bucket_keeper() -> Self {
        let mut publish = vec!["$JS.API.INFO".to_owned()];
        for bucket in [COLONY_BUCKET, PRESENCE_BUCKET] {
            publish.push(format!("$JS.API.STREAM.CREATE.{}", kv_stream(bucket)));
            publish.push(format!("$JS.API.STREAM.UPDATE.{}", kv_stream(bucket)));
        }
        Self { publish, subscribe: Vec::new() }
    }

    /// What `ants signer` allows itself on top of [`Permissions::for_enroll_approver`]: hearing every registration
    /// request and answering it. Leaf uplinks never carry these, as registration happens on the hub only.
    pub fn for_registrar() -> Self {
        Self {
            publish: vec![subject::ALL_LOGIN_REPLIES.to_owned(), subject::REGISTRATION_REPLIES.to_owned()],
            subscribe: vec![subject::ALL_LOGIN_REQUESTS.to_owned(), subject::REGISTRATION_API.to_owned()],
        }
    }
}
