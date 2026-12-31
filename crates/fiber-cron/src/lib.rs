//! UTC cron scheduling on Tokio.

use std::{
    future::Future,
    time::{Duration, SystemTime},
};

use chrono::{DateTime, Utc};
pub use croner::errors::CronError;
use croner::{
    Cron,
    parser::{CronParser, Seconds},
};

/// A UTC cron expression with an optional leading seconds field.
pub struct Schedule(Cron);

impl Schedule {
    /// Parse a UTC cron expression with five fields, or six with leading seconds.
    ///
    /// # Errors
    ///
    /// Returns a [`CronError`] if the expression is invalid.
    pub fn parse(expression: &str) -> Result<Self, CronError> {
        CronParser::builder()
            .seconds(Seconds::Optional)
            .build()
            .parse(expression)
            .map(Self)
    }

    /// Run future ticks one at a time, skipping ticks that occur during `invoke`.
    ///
    /// The callback gets the scheduled Unix timestamp in milliseconds. Dropping
    /// this future stops the scheduler, including any in-flight invocation.
    /// Run on Tokio with its time driver enabled.
    ///
    /// # Errors
    ///
    /// Returns a [`CronError`] if the schedule cannot determine another tick.
    pub async fn run<Fut>(&self, invoke: impl FnMut(i64) -> Fut) -> Result<(), CronError>
    where
        Fut: Future<Output = ()>,
    {
        self.run_until(invoke, std::future::pending()).await
    }

    /// Stop scheduling when `stop` resolves, allowing the current tick to finish.
    /// # Errors
    /// Returns an error if the schedule cannot determine another tick.
    pub async fn run_until<Fut>(
        &self,
        mut invoke: impl FnMut(i64) -> Fut,
        stop: impl Future<Output = ()>,
    ) -> Result<(), CronError>
    where
        Fut: Future<Output = ()>,
    {
        let mut after = SystemTime::now();
        tokio::pin!(stop);
        loop {
            let scheduled = self
                .0
                .find_next_occurrence(&DateTime::<Utc>::from(after), false)?;
            let scheduled_at: SystemTime = scheduled.into();
            tokio::select! {
                biased;
                () = &mut stop => return Ok(()),
                () = async {
                    while let Ok(delay) = scheduled_at.duration_since(SystemTime::now()) {
                        if delay.is_zero() {
                            break;
                        }
                        // A wall-clock adjustment can invalidate a long timer.
                        tokio::time::sleep(delay.min(Duration::from_secs(1))).await;
                    }
                } => {}
            }
            invoke(scheduled.timestamp_millis()).await;
            after = SystemTime::now().max(scheduled_at);
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};

    use super::Schedule;

    #[test]
    fn parses_minute_and_second_expressions_with_exclusive_utc_ticks() {
        let now = Utc.with_ymd_and_hms(2026, 12, 28, 9, 0, 0).unwrap();
        let cases = [("*/5 * * * *", 300), ("*/5 * * * * *", 5)];
        for (expression, seconds) in cases {
            let schedule = Schedule::parse(expression).unwrap();
            let tick = schedule.0.find_next_occurrence(&now, false).unwrap();
            assert_eq!((tick - now).num_seconds(), seconds);
        }
        assert!(Schedule::parse("not a cron expression").is_err());
    }
}
