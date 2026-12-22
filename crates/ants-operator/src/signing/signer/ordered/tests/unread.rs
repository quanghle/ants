//! Tests of requests the signer hears while the hub does not answer its reads: it answers them once it knows what to
//! answer, as the machine asks again.

use ants_proto::{IDENTITIES_BUCKET, TEAMS_BUCKET};

use super::moves::moving;
use super::*;
use crate::test_support::{Unread, fail_reads, put_team};

/// An ant's identity record not read in time, or a hub not answering for its bucket yet, fails no move.
#[tokio::test]
async fn a_move_goes_on_over_a_failed_read_of_the_signer() {
    let Some(colony) = Colony::start(Kind::Ant, Registered::default()).await else { return };
    let Colony { server, m1, m2, identity, old, .. } = &colony;
    let alice = colony.admin("alice", None);

    let checks = async {
        let there = moving("alice", &alice, m1, m2);
        assert!(identity.depart(there.id, &m2.machine, &p("alice")).await.unwrap());
        let new = KeyPair::new_user();
        fail_reads(server, IDENTITIES_BUCKET, Unread::Silent).await;
        m2.signed(&new, &there).await;
        assert!(identity.arrive(there.id, &m2.machine).await.unwrap());
        fail_reads(server, IDENTITIES_BUCKET, Unread::NoStream).await;
        assert_eq!(m1.revoked(old, &there).await, [old.public_key()]);
        assert_eq!((colony.live(), colony.sends_from().await), (vec![new.public_key()], vec!["m2"]));
    };
    Box::pin(colony.signing(checks)).await;
}

/// An add order is neither refused nor signed under a team's name while the signer cannot read the teams.
#[tokio::test]
async fn an_add_order_waits_for_the_teams_to_be_read() {
    let Some(colony) = Colony::start(Kind::Ant, Registered::default()).await else { return };
    let Colony { server, js, m1, .. } = &colony;
    let alice = colony.admin("alice", None);
    put_team(js, "crew").await;

    let checks = async {
        let leaf = Some(("m1", m1.uplink.as_path()));
        let ask = async |ant: &str| {
            let (key, order) = (KeyPair::new_user(), order("alice", &alice, "m1", ant, add()));
            fail_reads(server, TEAMS_BUCKET, Unread::Silent).await;
            ask_through(&m1.client, &m1.creds, leaf, ant, &key, &order, WAIT).await
        };
        let refused = refusal(ask("crew").await);
        assert!(refused.contains("the name crew is taken by a team"), "{refused}");
        let added = ask("dev-c").await;
        assert!(matches!(added, Some(EnrollReply::Approved { .. })), "{added:?}");
    };
    Box::pin(colony.signing(checks)).await;
}
