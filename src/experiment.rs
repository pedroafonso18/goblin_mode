use std::{
    io,
    num::NonZeroU32,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use tokio::{
    sync::watch,
    time::{self, Instant},
};

use crate::limits::{MAX_DELAY, MAX_EXPERIMENT_DURATION};

#[derive(Clone, Default)]
pub struct Experiments {
    state: Arc<Mutex<ExperimentState>>,
}

#[derive(Default)]
struct ExperimentState {
    last_id: u64,
    active: Option<ActiveExperiment>,
    shutting_down: bool,
}

struct ActiveExperiment {
    id: u64,
    delay: Duration,
    deadline: Instant,
    completion: watch::Sender<Option<EndReason>>,
}

pub struct RunningExperiment {
    pub id: u64,
    completion: watch::Receiver<Option<EndReason>>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EndReason {
    Expired,
    Cancelled,
    Shutdown,
}

pub fn parse_milliseconds(value: &str) -> Result<NonZeroU32, &'static str> {
    const INVALID_DURATION: &str = "expected a positive duration such as 250ms or 30s";

    let (amount, multiplier) = if let Some(amount) = value.strip_suffix("ms") {
        (amount, 1)
    } else if let Some(amount) = value.strip_suffix('s') {
        (amount, 1000)
    } else {
        return Err(INVALID_DURATION);
    };
    let amount = amount.parse::<u32>().map_err(|_| INVALID_DURATION)?;
    let milliseconds = amount.checked_mul(multiplier).ok_or(INVALID_DURATION)?;
    NonZeroU32::new(milliseconds).ok_or(INVALID_DURATION)
}

impl Experiments {
    pub fn start(&self, delay: Duration, duration: Duration) -> io::Result<RunningExperiment> {
        validate_latency(delay, duration)?;
        let mut state = self.state.lock().expect("experiment state lock poisoned");
        if state.shutting_down {
            return Err(io::Error::other("proxy is shutting down"));
        }

        let now = Instant::now();
        if let Some(active) = &state.active {
            if active.deadline > now {
                return Err(io::Error::other("an experiment is already running"));
            }
            state.finish(EndReason::Expired);
        }

        state.last_id += 1;
        let id = state.last_id;
        let deadline = now + duration;
        let (completion, receiver) = watch::channel(None);
        state.active = Some(ActiveExperiment {
            id,
            delay,
            deadline,
            completion,
        });

        let experiments = self.clone();
        let mut timer_completion = receiver.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = time::sleep_until(deadline) => experiments.finish(id, EndReason::Expired),
                _ = wait_for_completion(&mut timer_completion) => {}
            }
        });

        Ok(RunningExperiment {
            id,
            completion: receiver,
        })
    }

    pub fn cancel(&self, id: u64) {
        self.finish(id, EndReason::Cancelled);
    }

    fn finish(&self, id: u64, reason: EndReason) {
        let mut state = self.state.lock().expect("experiment state lock poisoned");
        if state.active.as_ref().is_some_and(|active| active.id == id) {
            state.finish(reason);
        }
    }

    pub fn shutdown(&self) {
        let mut state = self.state.lock().expect("experiment state lock poisoned");
        state.shutting_down = true;
        state.finish(EndReason::Shutdown);
    }

    pub async fn delay_request(&self) {
        let delay = {
            let state = self.state.lock().expect("experiment state lock poisoned");
            let now = Instant::now();
            state
                .active
                .as_ref()
                .filter(|active| active.deadline > now)
                .map(|active| {
                    (
                        (now + active.delay).min(active.deadline),
                        active.completion.subscribe(),
                    )
                })
        };
        if let Some((forward_at, mut completion)) = delay {
            tokio::select! {
                _ = time::sleep_until(forward_at) => {}
                _ = wait_for_completion(&mut completion) => {}
            }
        }
    }
}

pub fn validate_latency(delay: Duration, duration: Duration) -> io::Result<()> {
    if delay.is_zero() || delay > MAX_DELAY {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "delay must be greater than zero and at most {} ms",
                MAX_DELAY.as_millis()
            ),
        ));
    }
    if duration.is_zero() || duration > MAX_EXPERIMENT_DURATION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "duration must be greater than zero and at most {} ms",
                MAX_EXPERIMENT_DURATION.as_millis()
            ),
        ));
    }
    Ok(())
}

impl ExperimentState {
    fn finish(&mut self, reason: EndReason) {
        if let Some(active) = self.active.take() {
            let reason = if Instant::now() >= active.deadline {
                EndReason::Expired
            } else {
                reason
            };
            active.completion.send_replace(Some(reason));
        }
    }
}

impl RunningExperiment {
    pub async fn wait(&mut self) -> EndReason {
        wait_for_completion(&mut self.completion).await
    }
}

async fn wait_for_completion(completion: &mut watch::Receiver<Option<EndReason>>) -> EndReason {
    match completion.wait_for(Option::is_some).await {
        Ok(reason) => reason.expect("a completed experiment has an end reason"),
        Err(_) => EndReason::Shutdown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn deadline_releases_waiting_requests() {
        let experiments = Experiments::default();
        let mut run = experiments
            .start(MAX_DELAY, Duration::from_secs(2))
            .unwrap();
        let started = Instant::now();

        experiments.delay_request().await;

        assert_eq!(Instant::now() - started, Duration::from_secs(2));
        assert_eq!(run.wait().await, EndReason::Expired);
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_releases_waiting_requests() {
        let experiments = Experiments::default();
        let mut run = experiments
            .start(MAX_DELAY, Duration::from_secs(30))
            .unwrap();
        let started = Instant::now();
        let cancel = async {
            time::sleep(Duration::from_secs(1)).await;
            experiments.cancel(run.id);
        };

        tokio::join!(experiments.delay_request(), cancel);

        assert_eq!(Instant::now() - started, Duration::from_secs(1));
        assert_eq!(run.wait().await, EndReason::Cancelled);
    }

    #[tokio::test(start_paused = true)]
    async fn rejects_settings_outside_limits_before_starting() {
        let experiments = Experiments::default();
        let step = Duration::from_millis(1);

        assert!(experiments.start(Duration::ZERO, step).is_err());
        assert!(experiments.start(MAX_DELAY + step, step).is_err());
        assert!(experiments.start(step, Duration::ZERO).is_err());
        assert!(
            experiments
                .start(step, MAX_EXPERIMENT_DURATION + step)
                .is_err()
        );

        let experiment = experiments
            .start(MAX_DELAY, MAX_EXPERIMENT_DURATION)
            .unwrap();
        assert_eq!(experiment.id, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn overlapping_start_and_stale_cancellation_leave_the_active_run_intact() {
        let experiments = Experiments::default();
        let delay = Duration::from_secs(1);
        let duration = Duration::from_secs(30);
        let mut first = experiments.start(delay, duration).unwrap();
        assert!(experiments.start(delay, duration).is_err());
        experiments.cancel(first.id);
        assert_eq!(first.wait().await, EndReason::Cancelled);

        let mut second = experiments.start(delay, duration).unwrap();
        experiments.cancel(first.id);
        assert!(time::timeout(delay, second.wait()).await.is_err());
        experiments.shutdown();
        assert_eq!(second.wait().await, EndReason::Shutdown);
        assert!(experiments.start(delay, duration).is_err());
    }
}
