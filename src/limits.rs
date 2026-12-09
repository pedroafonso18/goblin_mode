use std::time::Duration;

pub const MAX_DELAY: Duration = Duration::from_secs(5);
pub const MAX_EXPERIMENT_DURATION: Duration = Duration::from_secs(60);
pub const MAX_IN_FLIGHT_REQUESTS: usize = 64;
pub const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(10);
