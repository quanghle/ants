//! Channel posts stored after the ant's consumer of them disappeared while nothing pulled from it, its daemon stopped
//! or the ant paused: answered once the ant is served again, and those answered before not once more. A consumer
//! deleted with its place forgotten, as a retirement does, starts with the posts stored from then on.

use ants_test_support::eventually;

use super::*;

impl Bus {
    /// The identity record of dev-a, as its daemon keeps it.
    async fn keep_identity(&mut self) -> crate::profile::identity::Identity {
        crate::hub::create_identities(&self.js).await.unwrap();
        let identity = crate::profile::identity::Identity::new(&self.js, None, &self.dev).await.unwrap();
        identity.ensure().await.unwrap();
        self.identity = Some(identity.clone());
        identity
    }

    async fn lose_posts(&self) {
        let consumer = ants_proto::chan_consumer(&self.dev);
        self.js.delete_consumer_from_stream(&consumer, ants_proto::STREAM).await.unwrap();
    }

    async fn mention(&self, channel: &ChannelId, text: &str) -> u64 {
        self.post(&ChannelPost::new(channel.clone(), ants_test_support::human(), format!("@dev-a {text}"))).await
    }
}

/// The post each prompt in `answered` asks to answer.
fn mentions(answered: &[String]) -> Vec<&str> {
    answered.iter().filter_map(|prompt| prompt.rsplit_once("@dev-a ")?.1.lines().next()).collect()
}

#[tokio::test]
async fn posts_stored_after_their_consumer_was_lost_while_the_daemon_was_stopped_are_answered() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    bus.keep_identity().await;
    let (ops, mut posts) = bus.channel("ops", &["dev-a"]).await;
    let (launch, log, _) = fake::launch();
    for text in ["one", "two", "three"] {
        bus.mention(&ops, text).await;
        let pool = Pool::new(launch.clone(), SessionStore::memory(), 2, IDLE);
        let ctrl_c = Arc::new(Semaphore::new(0));
        let check = async {
            let answer = next_post(&mut posts).await;
            assert!(answer.text.contains(&format!("@dev-a {text}")), "{}", answer.text);
            ctrl_c.add_permits(1);
        };
        tokio::join!(bus.serve(&pool, &ctrl_c), check);
        bus.lose_posts().await;
    }
    assert_eq!(mentions(&log.locked().answered), ["one", "two", "three"]);
}

#[tokio::test]
async fn posts_stored_after_their_consumer_was_lost_while_the_ant_was_paused_are_answered() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    bus.keep_identity().await;
    let (ops, mut posts) = bus.channel("ops", &["dev-a"]).await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let ctrl_c = Arc::new(Semaphore::new(0));
    bus.pause.replace(&crate::pause::Pause::new(true));
    let check = async {
        for text in ["one", "two", "three"] {
            let seq = bus.mention(&ops, text).await;
            bus.pause.replace(&crate::pause::Pause::new(false));
            let answer = next_post(&mut posts).await;
            assert!(answer.text.contains(&format!("@dev-a {text}")), "{}", answer.text);
            bus.until_posts_acked(seq).await;
            bus.pause.replace(&crate::pause::Pause::new(true));
            until("the colony to show the pause", || bus.workload.paused().is_some()).await;
            bus.lose_posts().await;
        }
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(mentions(&log.locked().answered), ["one", "two", "three"]);
}

/// As a retirement does, the ant served again later.
#[tokio::test]
async fn posts_stored_after_their_consumer_was_deleted_on_purpose_are_not_answered() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let identity = bus.keep_identity().await;
    let (ops, mut posts) = bus.channel("ops", &["dev-a"]).await;
    let (launch, log, _) = fake::launch();
    // Before the first start, before the retirement, after it, and after the second start.
    bus.lose_posts().await;
    bus.mention(&ops, "history").await;
    for text in ["one", "two"] {
        let pool = Pool::new(launch.clone(), SessionStore::memory(), 2, IDLE);
        let ctrl_c = Arc::new(Semaphore::new(0));
        let check = async {
            eventually("the consumer", async || {
                bus.stream.consumer_info(ants_proto::chan_consumer(&bus.dev)).await.is_ok()
            })
            .await;
            bus.mention(&ops, text).await;
            next_post(&mut posts).await;
            ctrl_c.add_permits(1);
        };
        tokio::join!(bus.serve(&pool, &ctrl_c), check);
        crate::profile::identity::forget_heard(&bus.js, None, &bus.dev).await.unwrap();
        bus::forget_retired(&bus.js, &bus.dev).await.unwrap();
        bus.mention(&ops, "retired").await;
    }
    assert_eq!(identity.read().await.unwrap().unwrap().heard, ants_proto::Heard::default());
    assert_eq!(mentions(&log.locked().answered), ["one", "two"]);
}
