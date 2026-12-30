//! Trail steps on the inbox of the ant answering them: a step the ant does not answer with a reply ends with a notice
//! to its conductor on the step's thread, replying to the step, so that the step's call raises in the script; one
//! whose turn asked a human tells the conductor so, and the answer after the human's is the step's reply. A re-ask is
//! answered as the step is.

use std::sync::Mutex;

use super::*;

/// A step of a run `lead` conducts, asking `text` of dev-a on a fresh thread owned by the human.
fn step_of(bus: &Bus, lead: &UserId, text: &str) -> Envelope {
    let step = ants_proto::TrailStep {
        run: ants_proto::RunId::generate(),
        call: 1,
        label: None,
        schema: None,
        trail: None,
        script: None,
        tip_key: None,
        bounds: ants_proto::StepBounds { steps: 10, turns: 50, until: chrono::Utc::now(), route: Vec::new() },
    };
    Envelope::new(lead.clone(), bus.dev.clone(), text).with_owner(Some(ants_test_support::human())).as_step(step)
}

/// The notice `notice` is, from dev-a to `lead` on the thread of `step` replying to it, of `kind`.
fn assert_step_notice(bus: &Bus, notice: &Envelope, step: &Envelope, kind: ants_proto::NoticeKind) {
    assert_eq!(
        (&notice.from, &notice.to, &notice.thread_id, notice.in_reply_to, notice.notice),
        (&bus.dev, &step.from, &step.thread_id, Some(step.id), Some(kind)),
        "{notice:?}"
    );
    assert!(notice.trail_step.is_none() && notice.escalation.is_none(), "{notice:?}");
}

#[tokio::test]
async fn a_leader_s_answer_on_a_trail_step_renews_its_escalation_without_prompting_the_conductor() {
    use crate::trail::TestStep;

    for state in [TestStep::Live, TestStep::Retired, TestStep::Record] {
        let Some((mut bus, mut to_human)) = Bus::start().await else { return };
        let [lead, boss, carol, dev] = ants(["lead", "boss", "carol", "dev"]);
        bus.chain = Chain { escalate_to: vec![lead.clone()], after: Some(Duration::from_secs(10)), ..Chain::default() };
        bus.put_colony(&lead, std::slice::from_ref(&boss)).await;
        let [mut to_lead, mut to_boss] = inboxes(&bus, &[lead.clone(), boss.clone()]).await;
        let trails = bus.conduct().await;
        let run_thread = ThreadId::generate();
        let human = ants_test_support::human();
        let start = crate::trail::StartRun {
            trail: ants_proto::TrailSource::Script(
                "meta = {\"name\": \"t\", \"description\": \"a test\", \"phases\": []}\nawait agent(\"test\", ant=\"dev\")"
                    .to_owned(),
            ),
            args: serde_json::Value::Null,
            owner: Some(human.clone()),
            origin: ants_proto::provider::Origin {
                by: ants_proto::provider::Starter::Human { user: human },
                channel: None,
            },
            untrusted_task: false,
            thread: run_thread.clone(),
            limits: ants_proto::TrailLimits::default(),
            spends_from: None,
            work_branch: None,
        };
        let run = trails.start(start).await.unwrap();
        let step = Envelope::new(bus.dev.clone(), dev.clone(), "test").as_step(ants_proto::TrailStep {
            run: run.clone(),
            call: 1,
            label: None,
            schema: None,
            trail: None,
            script: None,
            tip_key: None,
            bounds: ants_proto::StepBounds { steps: 10, turns: 50, until: chrono::Utc::now(), route: Vec::new() },
        });
        let record_only = matches!(state, TestStep::Record);
        trails.test_step(&run, &step, state).await;
        if record_only {
            drop(trails);
            assert!(bus.conduct().await.unfinished().is_empty(), "only the step's stored record survives");
        }
        let (launch, log, _) = fake::launch();
        let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
        let ctrl_c = Arc::new(Semaphore::new(0));
        let check = async {
            bus.send_spent(&carol, &step.thread_id, "stuck", None).await;
            let notice = next_envelope(&mut to_lead).await;
            let carried = notice.escalation.as_deref().expect("the escalation");
            assert_eq!((&carried.stuck, &carried.leader), (&bus.dev, &lead));
            assert!(bus.ledger.pending(&step.thread_id).await.unwrap().unwrap().deadline.is_some());
            let member = notice
                .reply(carol.clone(), "a member cannot settle it", Role::Ant)
                .unwrap()
                .with_escalation(Some(carried.clone()));
            let seq = bus::publish_json(&bus.js, member.subject(), &member, None).await.unwrap();
            bus.until_acked(seq).await;
            assert_eq!(bus.ledger.pending(&step.thread_id).await.unwrap().unwrap().renewed_by, None);
            let answer = notice.reply(lead.clone(), "go on", Role::Ant).unwrap().with_escalation(Some(carried.clone()));
            let seq = bus::publish_json(&bus.js, answer.subject(), &answer, None).await.unwrap();
            bus.until_acked(seq).await;

            let pending = bus.ledger.pending(&step.thread_id).await.unwrap().unwrap();
            assert_eq!(pending.renewed_by, Some(answer.id), "the leader settled this level");
            assert_eq!(pending.deadline, None, "the answered level cannot climb");
            assert!(!bus.ledger.deadlines().await.unwrap().contains_key(&step.thread_id));
            assert_eq!(log.locked().prompted, 0, "the conductor's harness is not prompted");
            let notes = read_notes(&bus, &run_thread).await;
            assert!(
                notes.iter().any(|note| {
                    note.text.contains("A turn_budget escalation from lead")
                        && note.text.contains(&step.thread_id.to_string())
                        && note.text.contains("go on")
                }),
                "{notes:?}"
            );
            assert!(timeout(QUIET, to_boss.next()).await.is_err());
            assert!(timeout(QUIET, to_human.next()).await.is_err());
            ctrl_c.add_permits(1);
        };
        tokio::join!(bus.serve(&pool, &ctrl_c), check);
        assert_eq!(bus.unacked().await, 0);
    }
}

async fn queued_assistant_question(
    bus: &Bus,
    answer: &Envelope,
    gate: &Arc<Semaphore>,
    log: &Arc<Mutex<fake::Log>>,
    deadline: i64,
) -> u64 {
    let (ordinary, _) = bus.send_from(ants(["carol"])[0].clone(), &answer.thread_id, "hold:\nordinary").await;
    until("the ordinary prompt to run", || log.locked().prompted == 1).await;
    assert!(log.locked().prompts[0].contains(&ordinary.text));
    let seq = bus::publish_json(&bus.js, answer.subject(), answer, None).await.unwrap();
    eventually_every(Duration::from_millis(10), WAIT, "the assistant's answer to queue", async || {
        let listed = queue_with(bus, QueueRequest::new(bus.dev.clone(), ants_test_support::human())).await;
        listed.messages.iter().any(|m| m.id == answer.id && !m.running)
    })
    .await;
    let pending = bus.ledger.pending(&answer.thread_id).await.unwrap().unwrap();
    assert_eq!(
        (pending.renewed_by, pending.deadline),
        (None, Some(deadline)),
        "the queued question is still the trail's"
    );
    assert_eq!(log.locked().prompted, 1, "the question's answer is not prompted early");
    gate.add_permits(1);
    seq
}

#[tokio::test]
async fn a_human_step_question_is_not_renewed_by_a_revoked_assistant() {
    use crate::people::humans::TestDevice;
    use crate::trail::TestStep;
    use ants_proto::{AssistantGrant, Escalation, EscalationReason, Question, Questions};

    for (standing, queued) in [(false, false), (true, false), (false, true), (true, true)] {
        let Some((mut bus, _)) = Bus::start().await else { return };
        let (human, assistant) = (ants_test_support::human(), ants(["pa"])[0].clone());
        let device = TestDevice::default();
        bus.humans = Registry::new(human.clone()).verifying_grants(Some(device.account()));
        let at = chrono::Utc::now();
        let grant = |humans: &Registry, assistant: Option<UserId>, at| {
            let mut grant = AssistantGrant::new(human.clone(), assistant, at, device.jwt(&human));
            grant.signature = device.sign(&grant.signed());
            humans.put_record(&grant.key(), Some(&serde_json::to_vec(&grant).unwrap()));
        };
        grant(&bus.humans, Some(assistant.clone()), at);
        assert!(bus.humans.honours_assistant(&human, &assistant, Some(&human)));
        let trails = bus.conduct().await;
        let escalator = Arc::new(bus.escalator());
        trails.with_escalator(escalator.clone());
        let run_thread = ThreadId::generate();
        let start = crate::trail::StartRun {
            trail: ants_proto::TrailSource::Script(
                "meta = {\"name\": \"t\", \"description\": \"a test\", \"phases\": []}\nawait human([\"Ship it?\"])"
                    .to_owned(),
            ),
            args: serde_json::Value::Null,
            owner: Some(human.clone()),
            origin: ants_proto::provider::Origin {
                by: ants_proto::provider::Starter::Human { user: human.clone() },
                channel: None,
            },
            untrusted_task: false,
            thread: run_thread.clone(),
            limits: ants_proto::TrailLimits::default(),
            spends_from: None,
            work_branch: None,
        };
        let run = trails.start(start).await.unwrap();
        let step = Envelope::new(bus.dev.clone(), human.clone(), "Ship it?");
        trails.test_step(&run, &step, TestStep::Human).await;
        let question = Question::new("Ship it?", &["yes".to_owned(), "no".to_owned()], true).unwrap();
        let asked = Envelope::asking(
            step.thread_id.clone(),
            bus.dev.clone(),
            human.clone(),
            Questions::new(vec![question]).unwrap(),
        );
        let escalation = Escalation::new(bus.dev.clone(), step.thread_id.clone(), EscalationReason::Question)
            .to_assistant(assistant.clone(), human.clone());
        let deadline = chrono::Utc::now().timestamp_millis() + 60_000;
        let pending = crate::limits::caps::Pending::of(
            escalation.clone(),
            vec![assistant.clone()],
            Some(deadline),
            &asked,
            "Ship it?".to_owned(),
        );
        bus.ledger.set_pending(&step.thread_id, Some(pending)).await.unwrap();
        if !standing {
            grant(&bus.humans, None, at + chrono::Duration::seconds(1));
            assert!(!bus.humans.honours_assistant(&human, &assistant, Some(&human)));
        }
        let answer = step.reply(assistant.clone(), "yes", Role::Ant).unwrap().with_escalation(Some(escalation));
        let (launch, log, gate) = fake::launch();
        let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
        let ctrl_c = Arc::new(Semaphore::new(0));
        let check = async {
            let seq = if queued {
                queued_assistant_question(&bus, &answer, &gate, &log, deadline).await
            } else {
                bus::publish_json(&bus.js, answer.subject(), &answer, None).await.unwrap()
            };
            bus.until_acked(seq).await;
            let pending = bus.ledger.pending(&step.thread_id).await.unwrap();
            if standing {
                assert!(pending.is_none(), "the valid assistant answered and ended the human() step's question");
            } else {
                let pending = pending.unwrap();
                assert_eq!((pending.renewed_by, pending.deadline), (None, Some(deadline)));
                assert!(bus.ledger.deadlines().await.unwrap().contains_key(&step.thread_id));
                let notes = read_notes(&bus, &run_thread).await;
                assert!(
                    notes
                        .iter()
                        .any(|note| note.text.contains("A question escalation from pa") && note.text.contains("yes")),
                    "{notes:?}"
                );
            }
            assert_eq!(log.locked().prompted, usize::from(queued), "only the ordinary prompt ran");
            ctrl_c.add_permits(1);
        };
        tokio::join!(bus.serve(&pool, &ctrl_c), check);
        assert_eq!(bus.unacked().await, 0);
    }
}

#[tokio::test]
async fn a_conductor_cancels_its_running_step_and_frees_the_harness_without_reprompting() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 1, IDLE);
    let lead = "lead".parse().unwrap();
    let step = step_of(&bus, &lead, "stall");
    let seq = bus::publish_json(&bus.js, step.subject(), &step, None).await.unwrap();
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        until("the conductor's step to run", || log.locked().prompted == 1).await;
        assert!(bus.cancels.cancel_step(&step.thread_id, step.id, &lead));
        let reply = next_envelope(&mut replies).await;
        assert_eq!((reply.to, reply.in_reply_to), (lead.clone(), Some(step.id)));
        assert!(reply.text.contains("because its trail run stopped"), "{}", reply.text);
        bus.until_acked(seq).await;
        assert!(!bus.cancels.cancel_step(&step.thread_id, step.id, &lead));
        let thread = ThreadId::generate();
        bus.send(&thread, "next").await;
        assert_eq!(next_reply(&mut to_human).await, (thread, "next".to_owned()));
        stop.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &stop), check);
    let log = log.locked();
    assert_eq!((log.prompted, log.cancelled), (2, 1));
}

#[tokio::test]
async fn a_conductor_withdraws_its_queued_step_without_prompting_it() {
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 1, IDLE);
    let lead = "lead".parse().unwrap();
    let first = step_of(&bus, &lead, "hold first");
    let mut queued = step_of(&bus, &lead, "never");
    queued.thread_id = first.thread_id.clone();
    bus::publish_json(&bus.js, first.subject(), &first, None).await.unwrap();
    let seq = bus::publish_json(&bus.js, queued.subject(), &queued, None).await.unwrap();
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        until("the first step to run", || log.locked().prompted == 1).await;
        assert!(!bus.cancels.cancel_step(&queued.thread_id, queued.id, &lead));
        let marks = crate::delivery::attempts::Attempts::new(bus.markers.clone(), bus.dev.clone());
        assert_eq!(marks.withdraw(&queued.id, &lead, None).await.unwrap(), None);
        gate.add_permits(1);
        let reply = next_envelope(&mut replies).await;
        assert_eq!(reply.in_reply_to, Some(first.id));
        let withdrawn = next_envelope(&mut replies).await;
        assert_eq!(withdrawn.in_reply_to, Some(queued.id));
        assert!(withdrawn.text.contains("Withdrawn by lead"), "{}", withdrawn.text);
        bus.until_acked(seq).await;
        stop.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &stop), check);
    assert_eq!(log.locked().prompts, ["hold first"]);
}

#[cfg(unix)]
#[tokio::test]
async fn cancelling_a_running_step_keeps_its_worktree_and_uncommitted_changes() {
    use crate::test_support::{repo, run};

    let Some(repo) = repo("trail-stop-worktree") else { return };
    let Some((bus, _)) = Bus::start().await else { return };
    let mut replies = bus.replies().await;
    let home = repo.parent().unwrap().join("home");
    let worktrees = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch.in_dir(repo.clone()), SessionStore::memory(), 1, IDLE).with_worktrees(worktrees);
    let lead = "lead".parse().unwrap();
    let step = step_of(&bus, &lead, "stall");
    let path = home.join("worktrees").join(step.thread_id.as_str());
    bus::publish_json(&bus.js, step.subject(), &step, None).await.unwrap();
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        until("the step to run in its worktree", || log.locked().prompted == 1).await;
        assert_eq!(log.locked().cwds.as_slice(), [path.as_path()]);
        std::fs::write(path.join("sub/file"), "uncommitted").unwrap();
        std::fs::write(path.join("untracked"), "also kept").unwrap();
        assert!(bus.cancels.cancel_step(&step.thread_id, step.id, &lead));
        let reply = next_envelope(&mut replies).await;
        assert!(reply.text.contains("because its trail run stopped"), "{}", reply.text);
        assert_eq!(std::fs::read_to_string(path.join("sub/file")).unwrap(), "uncommitted");
        assert_eq!(std::fs::read_to_string(path.join("untracked")).unwrap(), "also kept");
        assert!(run(&repo, &["worktree", "list", "--porcelain"]).contains(path.to_str().unwrap()));
        stop.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &stop), check);
    assert_eq!(log.locked().cancelled, 1);
}

#[tokio::test]
async fn a_step_to_a_capped_ant_or_out_of_turns_is_turned_away_with_a_notice_to_its_conductor() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.ledger = Arc::new(Ledger::memory(bus.dev.clone(), Caps { daily_tokens: Some(1), ..Caps::default() }));
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let [lead] = ants(["lead"]);
    let [mut to_lead] = inboxes(&bus, std::slice::from_ref(&lead).try_into().unwrap()).await;
    let mut spent = step_of(&bus, &lead, "no turns");
    spent.turn_budget = 0;
    let spent_seq = bus::publish_json(&bus.js, spent.subject(), &spent, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut to_lead).await;
        assert_step_notice(&bus, &notice, &spent, ants_proto::NoticeKind::Unanswered);
        assert_eq!(
            notice.text,
            "[ants] Turn budget spent: the step's thread has no turns left; dev-a does not answer the step."
        );
        assert_eq!(notice.turn_budget, 0, "the notice spends no turn");
        bus.until_acked(spent_seq).await;

        // A day's spend past the cap: the next step is turned away, not escalated.
        let spend = crate::harness::Spend::Tokens(2);
        bus.ledger.record(&ThreadId::generate(), &spend).await.unwrap();
        let capped = step_of(&bus, &lead, "capped");
        let seq = bus::publish_json(&bus.js, capped.subject(), &capped, None).await.unwrap();
        let notice = next_envelope(&mut to_lead).await;
        assert_step_notice(&bus, &notice, &capped, ants_proto::NoticeKind::Unanswered);
        let cap = "Daily token cap of dev-a reached (2 of 1 tokens today; resets at 00:00 UTC)";
        assert_eq!(notice.text, format!("[ants] {cap}; dev-a does not answer the step."));
        bus.until_acked(seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert!(log.locked().prompts.is_empty(), "neither step prompted the harness");
    let quiet = Duration::from_millis(200);
    assert!(timeout(quiet, to_human.next()).await.is_err(), "nothing escalated to the human");
    assert!(timeout(quiet, to_lead.next()).await.is_err(), "one notice each");
}

/// A step's prompt cut at its time limit answers no step, however much of an answer it streamed: its conductor gets an
/// unanswered notice, so the step's call raises in the script rather than taking a verdict the prompt never finished.
#[tokio::test]
async fn a_step_whose_prompt_reached_its_time_limit_ends_with_an_unanswered_notice_to_its_conductor() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.limits = PromptLimits {
        timeout: Some(Duration::from_millis(300)),
        stall_report: None,
        stall_cancel: None,
        ..PromptLimits::default()
    };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let [lead] = ants(["lead"]);
    let [mut to_lead] = inboxes(&bus, std::slice::from_ref(&lead).try_into().unwrap()).await;
    let step = step_of(&bus, &lead, "stall");
    bus::publish_json(&bus.js, step.subject(), &step, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut to_lead).await;
        assert_step_notice(&bus, &notice, &step, ants_proto::NoticeKind::Unanswered);
        let limit = "Prompt time limit reached (300ms)";
        let cut = format!("[ants] {limit}; dev-a does not answer the step: its prompt was cut short.\n\npartial\n\n");
        assert_eq!(notice.text, format!("{cut}[ants] {limit}; the prompt was cancelled."));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().cancelled, 1);
    let quiet = Duration::from_millis(200);
    assert!(timeout(quiet, to_lead.next()).await.is_err(), "the notice alone, no reply");
    assert!(timeout(quiet, to_human.next()).await.is_err(), "nothing escalated: the step's call fails instead");
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_re_ask_replying_to_the_ant_s_answer_is_prompted_and_answered() {
    let Some((bus, _to_human)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let [lead] = ants(["lead"]);
    let [mut to_lead] = inboxes(&bus, std::slice::from_ref(&lead).try_into().unwrap()).await;
    let mut again = step_of(&bus, &lead, "again");
    again.in_reply_to = Some(Uuid::now_v7());
    bus::publish_json(&bus.js, again.subject(), &again, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let reply = next_envelope(&mut to_lead).await;
        assert_eq!((&reply.from, reply.in_reply_to, reply.notice), (&bus.dev, Some(again.id), None), "{reply:?}");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().prompts.len(), 1);
}

#[tokio::test]
async fn a_dead_lettered_step_tells_its_conductor_with_the_dead_letter_s_error() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let [lead] = ants(["lead"]);
    let [mut to_lead] = inboxes(&bus, std::slice::from_ref(&lead).try_into().unwrap()).await;
    let step = step_of(&bus, &lead, "doomed");
    bus::publish_json(&bus.js, step.subject(), &step, None).await.unwrap();
    gate.add_permits(MAX_ATTEMPTS as usize);

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut to_lead).await;
        assert_step_notice(&bus, &notice, &step, ants_proto::NoticeKind::GaveUp);
        let gave_up = format!("Gave up on the message from lead after {MAX_ATTEMPTS} deliveries: ");
        assert!(notice.text.starts_with(&gave_up) && notice.text.contains("doomed"), "{}", notice.text);
        assert!(notice.text.contains("`ants dead replay "), "{}", notice.text);
        let owner = next_envelope(&mut to_human).await;
        assert_eq!((owner.notice, owner.text), (notice.notice, notice.text), "the owner is told as well");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().doomed_failed, MAX_ATTEMPTS as usize);
    assert_eq!(dead::list(&bus.stream).await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_step_whose_prompt_a_human_steered_ends_with_a_steered_notice_to_its_conductor() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, gate) = fake::launch();
    log.locked().knobs.steers = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let [lead] = ants(["lead"]);
    let [mut to_lead] = inboxes(&bus, std::slice::from_ref(&lead).try_into().unwrap()).await;
    let step = step_of(&bus, &lead, "hold a");
    bus::publish_json(&bus.js, step.subject(), &step, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the step's prompt to run", || log.locked().prompted == 1).await;
        let (steer, _) = bus.send(&step.thread_id, "b").await;
        until("the human's message to join", || log.locked().steered.len() == 1).await;
        gate.add_permits(1);
        let notice = next_envelope(&mut to_lead).await;
        assert_step_notice(&bus, &notice, &step, ants_proto::NoticeKind::Steered);
        let by = ants_test_support::human();
        let id = steer.id;
        assert_eq!(
            notice.text,
            format!("[ants] {by} steered the prompt answering the step with message {id}, which takes the answer.")
        );
        let answer = next_envelope(&mut to_human).await;
        assert_eq!(answer.in_reply_to, Some(steer.id), "the answer goes to the human");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_step_whose_turn_asked_a_human_is_answered_by_the_ant_s_answer_after_the_human_s() {
    use ants_proto::{NoReplyWhy, TimelineEntry};

    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let home = bus._server.dir().join("asked");
    std::fs::create_dir_all(&home).unwrap();
    let (outbox, colony) = (crate::mcp::jetstream_outbox(bus.js.clone()), crate::mcp::jetstream_colony(bus.js.clone()));
    let notes = Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone()));
    let mcp = Mcp::start(bus.dev.clone(), &home, outbox, colony, notes, bus.humans.clone(), None).await;
    bus.mcp = Some(mcp.unwrap());
    let [lead] = ants(["lead"]);
    let [mut to_lead] = inboxes(&bus, std::slice::from_ref(&lead).try_into().unwrap()).await;
    let step = step_of(&bus, &lead, "hold: deploy?");
    bus::publish_json(&bus.js, step.subject(), &step, None).await.unwrap();
    let human = ants_test_support::human();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let mcp = bus.mcp.as_ref().unwrap();
        until("the step's prompt to run", || log.locked().prompted == 1).await;
        let questions = serde_json::json!({"questions": [{"question": "Ship it?", "options": ["yes", "no"]}]});
        let asked = call_tool(mcp, &step.thread_id, "ask_human", questions).await;
        assert_ne!(asked.is_error, Some(true), "{asked:?}");
        assert!(format!("{asked:?}").contains("This turn sends the trail step no reply"), "{asked:?}");
        let question = next_envelope(&mut to_human).await;
        assert!(question.question.is_some(), "{question:?}");
        gate.add_permits(1);
        let notice = next_envelope(&mut to_lead).await;
        assert_step_notice(&bus, &notice, &step, ants_proto::NoticeKind::Asked);
        assert_eq!(notice.text, format!("[ants] dev-a asked {human} and answers the step once answered."));
        let (message, entry) = no_reply_on(&bus, &step.thread_id).await;
        assert_eq!(message, step.id);
        let TimelineEntry::NoReply { why, reason, .. } = entry else { panic!("{entry:?}") };
        assert_eq!((why, reason), (NoReplyWhy::Asked, Some(format!("asked {human}"))));

        // The human's answer: the ant's answer to it is the step's reply, to the conductor.
        bus.send(&step.thread_id, "hold: yes").await;
        until("the answer's prompt to run", || log.locked().prompted == 2).await;
        gate.add_permits(1);
        let reply = next_envelope(&mut to_lead).await;
        assert_eq!(
            (&reply.from, &reply.thread_id, reply.in_reply_to, reply.notice, reply.turn_budget),
            (&bus.dev, &step.thread_id, Some(step.id), None, step.turn_budget - 1),
            "{reply:?}"
        );
        assert!(reply.text.ends_with("hold: yes"), "{}", reply.text);

        // Answered, the step waits no more: the human's next message is answered to the human.
        bus.send(&step.thread_id, "hold: thanks").await;
        until("the next prompt to run", || log.locked().prompted == 3).await;
        gate.add_permits(1);
        assert_eq!(next_reply(&mut to_human).await, (step.thread_id.clone(), "hold: thanks".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
    assert!(timeout(Duration::from_millis(200), to_lead.next()).await.is_err(), "the step has one reply");
}
