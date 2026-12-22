//! Fixtures of presence: the devices of humans.

use ants_daemon::bus;
use ants_proto::{DeviceId, Role, UserId};
use async_nats::jetstream;

use crate::test_support::{PATIENT, Server};

/// A patient connection of a new device of `human`, with credentials of its own, and the device's id: assert a
/// denial on it with [`denied`](crate::test_support::denied).
pub(crate) async fn device(server: &Server, human: &UserId, label: &str) -> (jetstream::Context, DeviceId) {
    let creds = server.dir().join(format!("{human}-{label}.creds"));
    let permissions = ants_proto::Permissions::for_user(human, Role::Human);
    let team = server.dir().join("auth");
    let device =
        crate::auth::Issue::new(&team, human, Role::Human.into(), permissions).labelled(Some(label)).into_file(&creds);
    let device = device.unwrap().expect("a human's device");
    let (_, mut js) = bus::connect(&server.url, Some(&creds), None, human, "test").await.unwrap();
    js.set_timeout(PATIENT);
    (js, device)
}

/// A patient connection of a new web page of `human`, with web credentials of its own ([`Permissions::for_web`]), and the
/// device's id.
///
/// [`Permissions::for_web`]: ants_proto::Permissions::for_web
pub(crate) async fn page(server: &Server, human: &UserId) -> (jetstream::Context, DeviceId) {
    let creds = server.dir().join(format!("{human}-web.creds"));
    let team = server.dir().join("auth");
    let new = crate::auth::Registered { label: Some("browser"), web: true, ..Default::default() };
    let permissions = ants_proto::Permissions::for_web(human);
    let issued = crate::auth::Issue::new(&team, human, Role::Human.into(), permissions).with(&new).into_file(&creds);
    let device = issued.unwrap().expect("a page's device");
    let (_, mut js) = bus::connect(&server.url, Some(&creds), None, human, "test").await.unwrap();
    js.set_timeout(PATIENT);
    (js, device)
}
