//! Keeps the machine awake and enables high-resolution 1ms OS timers while a transfer is in flight.
//! The guard is dropped as soon as the transfer task ends (success, cancel or drop).

#[cfg(target_os = "windows")]
struct TimerPeriodGuard(bool);

#[cfg(target_os = "windows")]
impl TimerPeriodGuard {
    fn acquire() -> Self {
        #[link(name = "winmm")]
        extern "system" {
            fn timeBeginPeriod(uPeriod: u32) -> u32;
        }
        let ok = unsafe { timeBeginPeriod(1) } == 0;
        Self(ok)
    }
}

#[cfg(target_os = "windows")]
impl Drop for TimerPeriodGuard {
    fn drop(&mut self) {
        if self.0 {
            #[link(name = "winmm")]
            extern "system" {
                fn timeEndPeriod(uPeriod: u32) -> u32;
            }
            unsafe {
                timeEndPeriod(1);
            }
        }
    }
}

pub struct SleepGuard {
    #[cfg(not(any(target_os = "android", target_os = "ios")))]
    _inner: Option<keepawake::KeepAwake>,
    #[cfg(target_os = "windows")]
    _timer: TimerPeriodGuard,
}

pub fn engage() -> SleepGuard {
    #[cfg(any(target_os = "android", target_os = "ios"))]
    {
        // On Android, PowerManager.PARTIAL_WAKE_LOCK + WifiLock + MulticastLock are managed by
        // `TossTransferService.kt` ForegroundService.
        return SleepGuard {};
    }

    #[cfg(not(any(target_os = "android", target_os = "ios")))]
    {
        #[cfg(target_os = "windows")]
        let timer = TimerPeriodGuard::acquire();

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
                #[cfg(target_os = "windows")]
                _timer: timer,
            },
            Err(err) => {
                tracing::warn!("could not inhibit sleep: {err}");
                SleepGuard {
                    _inner: None,
                    #[cfg(target_os = "windows")]
                    _timer: timer,
                }
            }
        }
    }
}
