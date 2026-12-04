//! Tests of requests asked again once the uplink credentials they carried changed: the signer decides anew, which signs
//! no other key, brings back no revoked one and takes nothing from an ant added again.

use ants_daemon::teams;

use super::*;
use crate::credentials::revoke;

impl Host {
    /// Have the leaf node use `uplink`, the text of earlier uplink credentials, renewed with a new key, as if `ants renew`
    /// had read them before the signer answered.
    fn renew_uplink(&self, colony: &Colony, uplink: &[u8]) {
        std::fs::write(&self.uplink, uplink).unwrap();
        let (jwt, key) = (auth::read_creds(&self.uplink).unwrap().0, KeyPair::new_user());
        let renewed = auth::renew(&colony.auth(), &jwt, &key.public_key(), None).unwrap();
        std::fs::write(&self.uplink, creds::text(&renewed.jwt, &key.seed().unwrap())).unwrap();
    }
}

/// An add order has its one key signed again for an uplink that changed, as long as the order is an admin's and the key
/// live; a request repeated with the same uplink gets the answer it got.
#[tokio::test]
async fn an_add_order_asked_again_for_a_changed_uplink_signs_its_own_live_key_only() {
    let Some(colony) = Colony::start(Kind::Ant, Registered::default()).await else { return };
    let Colony { m1, old, .. } = &colony;
    let alice = colony.admin("alice", None);
    let (new, other, third) = (KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user());

    let checks = async {
        m1.revoked(old, &order("alice", &alice, "m1", "dev-a", AdminOp::Retire)).await;
        let added = order("alice", &alice, "m1", "dev-a", add());
        let before = std::fs::read(&m1.uplink).unwrap();
        let first = m1.ask(&new, &added).await;
        std::fs::write(&m1.uplink, &before).unwrap();
        assert_eq!(m1.ask(&new, &added).await, first, "repeated");
        assert_eq!(colony.sends_from().await, ["m1"]);

        m1.renew_uplink(&colony, &before);
        let (claims, _) = ants_proto::verified_jwt(&m1.signed(&new, &added).await).unwrap();
        assert_eq!((claims.sub, claims.name.as_str()), (new.public_key(), "dev-a"));
        assert_eq!((colony.live(), colony.sends_from().await), (vec![new.public_key()], vec!["m1"]));
        m1.renew_uplink(&colony, &before);
        let refused = m1.refused(&other, &added).await;
        assert!(refused.contains("signed already"), "{refused}");

        revoke::revoke(&colony.auth(), None, &[new.public_key()]).unwrap();
        let refused = m1.refused(&new, &added).await;
        assert!(refused.contains("is revoked"), "{refused}");
        assert!(colony.live().is_empty());

        let added = order("alice", &alice, "m1", "dev-a", add());
        m1.signed(&third, &added).await;
        revoke::revoke(&colony.auth(), None, &[auth::read_creds(&alice).unwrap().1.public_key()]).unwrap();
        m1.renew_uplink(&colony, &before);
        let refused = m1.refused(&third, &added).await;
        assert!(refused.contains("signed by revoked credentials"), "{refused}");
    };
    Box::pin(colony.signing(checks)).await;
}

/// A retire order revokes nothing more when asked again for an uplink that changed, which it has renewed without the
/// ant; once the ant was added again, the order leaves it its key, its team and its leaf node.
#[tokio::test]
async fn a_retire_order_asked_again_takes_nothing_from_the_ant_added_again() {
    let Some(colony) = Colony::start(Kind::Ant, Registered::default()).await else { return };
    let Colony { js, m1, old, .. } = &colony;
    let alice = colony.admin("alice", None);
    let before = std::fs::read(&m1.uplink).unwrap();

    let checks = async {
        let retired = order("alice", &alice, "m1", "dev-a", AdminOp::Retire);
        assert_eq!(m1.revoked(old, &retired).await, [old.public_key()]);
        std::fs::write(&m1.uplink, &before).unwrap();
        assert_eq!(m1.revoked(old, &retired).await, [old.public_key()], "repeated");
        m1.renew_uplink(&colony, &before);
        assert!(m1.revoked(old, &retired).await.is_empty());
        assert_eq!(colony.sends_from().await, Vec::<&str>::new());

        let new = KeyPair::new_user();
        m1.signed(&new, &order("alice", &alice, "m1", "dev-a", add())).await;
        crate::test_support::put_team(js, "crew").await;
        let kv = teams::open(js, None).await.unwrap();
        let (mut directory, last) = teams::read_checked(&kv).await.unwrap();
        directory.add(&p("crew"), &p("dev-a")).unwrap();
        assert!(teams::write(&kv, &directory, last).await.unwrap());

        let reply = m1.ask(old, &retired).await;
        let EnrollReply::Retired { revoked, leaf_jwt: None, leaf_error: Some(why), .. } = reply else {
            panic!("nothing left to retire: {reply:?}")
        };
        assert!(revoked.is_empty() && why.contains("dev-a holds a live key issued since"), "{revoked:?}: {why}");
        assert_eq!((colony.live(), colony.sends_from().await), (vec![new.public_key()], vec!["m1"]));
        let (directory, _) = teams::read_checked(&kv).await.unwrap();
        assert_eq!(directory.holder(&p("dev-a")).map(|team| &team.team), Some(&p("crew")));
    };
    Box::pin(colony.signing(checks)).await;
}
