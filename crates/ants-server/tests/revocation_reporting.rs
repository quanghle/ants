//! The operator's revocation reporter reaches the real HTTP service idempotently.

use ants_operator::{auth, credentials};

#[tokio::test]
async fn reporter_uses_a_uuid_and_accepts_the_post_epoch() {
    let dir = ants_test_support::scratch_dir("revocation-reporter");
    let auth_dir = dir.join("auth");
    auth::init(&auth_dir).unwrap();
    let account = auth::account_key(&auth_dir).unwrap();
    let key = nkeys::KeyPair::new_user();
    credentials::revoke::revoke(&auth_dir, None, &[key.public_key()]).unwrap();
    let config = ants_server::Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{account}\"\nstate_dir = \"{}\"",
        dir.join("state").display()
    ))
    .unwrap();
    let service = ants_server::Service::new(config).unwrap();
    let listener = service.bind().await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let accepting = service.clone();
    let task = tokio::spawn(async move { accepting.accept(listener).await.unwrap() });
    credentials::report::to_service_at(&auth_dir, &url).await.unwrap();
    credentials::report::to_service_at(&auth_dir, &url).await.unwrap();
    assert_eq!(service.colony(&account).unwrap().epoch(), 1);
    task.abort();
    let _ = task.await;
    std::fs::remove_dir_all(dir).unwrap();
}
