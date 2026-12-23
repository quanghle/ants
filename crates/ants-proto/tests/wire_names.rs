//! The `as_str` of each wire enum is the name serde writes for the variant, for every variant: a hand-written table
//! cannot drift from the wire.

use ants_proto::forge::{ForgePullState, ForgeRunState};
use ants_proto::{
    Activity, AttemptEnd, ChangeKind, ChannelNotify, DecidedBy, DepKind, DueReason, EscalationReason, Following,
    MoveKind, NavigateAction, NavigationKind, NoticeKind, OrderState, PromptEnd, RatingOutcome, State, StepStage,
    TaskKind, TaskState, TipVerdict, Verdict, WaitKind,
};

/// Asserts that `as_str` of each variant listed is what serde writes for it. A variant missing from the list fails to
/// compile.
macro_rules! named_as_on_the_wire {
    ($enum:ident: $($variant:ident),+ $(,)?) => {
        for value in [$($enum::$variant),+] {
            match value {
                $($enum::$variant)|+ => {}
            }
            assert_eq!(serde_json::to_value(value).unwrap(), value.as_str(), "{value:?}");
        }
    };
}

#[test]
fn every_wire_enum_s_as_str_is_the_name_serde_writes() {
    named_as_on_the_wire!(Activity: Idle, Working, Unknown);
    named_as_on_the_wire!(AttemptEnd: Done, Failed, Released, Lost, Interrupted, Stalled);
    named_as_on_the_wire!(ChannelNotify: All, Humans, Mentions);
    named_as_on_the_wire!(DecidedBy: Human, Chain, Expiry, Cancelled);
    named_as_on_the_wire!(DepKind: Blocks, ParentChild, DiscoveredFrom, Related);
    named_as_on_the_wire!(DueReason: Ready, Pool, WaitFired, Running, Parked);
    named_as_on_the_wire!(EscalationReason:
        TurnBudget, Cap, Notes, DeadLetter, Approval, Asked, ContextWindow, Harness, Storage, Question, Unknown
    );
    named_as_on_the_wire!(Following: Inbox, Approvals);
    named_as_on_the_wire!(ForgePullState: Open, Closed, Landed);
    named_as_on_the_wire!(ForgeRunState: Queued, Running, Success, Failure, Cancelled, Skipped);
    named_as_on_the_wire!(NoticeKind:
        Spend, SignedOut, Quota, Failing, NoFallback, GaveUp, Withdrawn, Expired, Unserved, Assistant, InPlace,
        RequestExpired, RequestCancelled, Steered, McpSignIn, RunSpent, RouteChange, Navigate, Unanswered, Asked,
        Stalled, TaskAssigned, TaskWaiting, TaskStalled, BoardEmpty, ModelUnavailable, Worktree
    );
    named_as_on_the_wire!(OrderState: Pending, Held, Underway, Applied, Refused);
    named_as_on_the_wire!(PromptEnd: Replied, NoReply, Cancelled, Capped, Failed, Unknown);
    named_as_on_the_wire!(ChangeKind: Detour, Switch, SwitchAndReturn);
    named_as_on_the_wire!(MoveKind: Start, Goto, Fork, Switch, Detour, Return);
    named_as_on_the_wire!(NavigateAction: Go, Detour, Finish, Take, Refuse);
    named_as_on_the_wire!(NavigationKind: Fork, Freehand, Request, Start);
    named_as_on_the_wire!(RatingOutcome: Worked, Partly, Failed);
    named_as_on_the_wire!(State: Working, WaitingApproval, Idle, Failed, SignedOut);
    named_as_on_the_wire!(StepStage: Started, Asked, Answered, Failed, Dropped);
    named_as_on_the_wire!(TaskKind: Task, Bug, Review, Decision, Epic);
    named_as_on_the_wire!(TaskState: Open, Active, Waiting, Stalled, Deferred, Done, Failed);
    named_as_on_the_wire!(TipVerdict: Helpful, Stale, Wrong);
    named_as_on_the_wire!(Verdict: AllowOnce, AllowAlways, Reject);
    named_as_on_the_wire!(WaitKind: Task, PullRequest, CiRun, Command, Person, Input, Time, Review);
}
