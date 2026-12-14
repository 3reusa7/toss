//! Keeps the machine awake while a transfer is in flight.
//! The guard is dropped as soon as the transfer task ends (success, cancel or drop).

pub struct SleepGuard {
    _inner: Option<keepawake::KeepAwake>,
}

pub fn engage() -> SleepGuard {
    let created = keepawake::Builder::default()
        .display(false)
        .idle(true)
        .sleep(true)
        .reason("Toss file transfer")
        .app_name("Toss")
        .app_reverse_domain("app.toss.desktop")
        .create();

    match created {
        Ok(awake) => SleepGuard {
            _inner: Some(awake),
        },
        Err(err) => {
            tracing::warn!("could not inhibit sleep: {err}");
            SleepGuard { _inner: None }
        }
    }
}
