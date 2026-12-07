use std::time::{Duration, Instant};

pub const HOLD: Duration = Duration::from_secs(10);
pub const CALM: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    Healthy,
    Holding(Instant),
    Tripped(Instant),
    Calm(Instant),
}

impl Health {
    #[must_use]
    pub fn observe(self, now: Instant, tripped: bool) -> Self {
        match (self, tripped) {
            (Self::Healthy, true) => Self::Holding(now),
            (Self::Holding(since), true) if now.duration_since(since) >= HOLD => Self::Tripped(since),
            (Self::Holding(_), false) => Self::Healthy,
            (Self::Tripped(_), false) => Self::Calm(now),
            (Self::Calm(_), true) => Self::Tripped(now),
            (Self::Calm(since), false) if now.duration_since(since) >= CALM => Self::Healthy,
            (health, _) => health,
        }
    }

    #[must_use]
    pub fn due(self, now: Instant) -> bool {
        matches!(self, Self::Tripped(since) if now.duration_since(since) >= HOLD)
    }

    #[must_use]
    pub fn acted(self, now: Instant) -> Self {
        match self {
            Self::Tripped(_) => Self::Tripped(now),
            health => health,
        }
    }

    #[must_use]
    pub fn deteriorated(self) -> bool {
        matches!(self, Self::Tripped(_) | Self::Calm(_))
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::Health;

    fn observed(mut health: Health, start: Instant, seconds: std::ops::RangeInclusive<u64>, tripped: bool) -> Health {
        for second in seconds {
            health = health.observe(start + Duration::from_secs(second), tripped);
        }
        health
    }

    #[test]
    fn nine_seconds_of_trips_stay_healthy() {
        let start = Instant::now();

        let health = observed(Health::Healthy, start, 0..=9, true);

        assert_eq!(health, Health::Holding(start));
        assert!(!health.deteriorated());
        assert!(!health.due(start + Duration::from_secs(9)));
    }

    #[test]
    fn ten_seconds_of_trips_deteriorate_and_a_stop_is_due() {
        let start = Instant::now();

        let health = observed(Health::Healthy, start, 0..=10, true);

        assert_eq!(health, Health::Tripped(start));
        assert!(health.deteriorated());
        assert!(health.due(start + Duration::from_secs(10)));
    }

    #[test]
    fn a_calm_reading_while_holding_is_healthy_again() {
        let start = Instant::now();

        let health = observed(Health::Healthy, start, 0..=9, true).observe(start + Duration::from_secs(10), false);

        assert_eq!(health, Health::Healthy);
    }

    #[test]
    fn fifty_nine_seconds_of_calm_stay_deteriorated() {
        let start = Instant::now();
        let tripped = observed(Health::Healthy, start, 0..=10, true);

        let health = observed(tripped, start, 11..=70, false);

        assert_eq!(health, Health::Calm(start + Duration::from_secs(11)));
        assert!(health.deteriorated());
        assert!(!health.due(start + Duration::from_secs(70)));
    }

    #[test]
    fn sixty_seconds_of_calm_recover() {
        let start = Instant::now();
        let tripped = observed(Health::Healthy, start, 0..=10, true);

        let health = observed(tripped, start, 11..=71, false);

        assert_eq!(health, Health::Healthy);
        assert!(!health.deteriorated());
    }

    #[test]
    fn a_trip_while_calm_deteriorates_again_without_a_stop_due() {
        let start = Instant::now();
        let tripped = observed(Health::Healthy, start, 0..=10, true);
        let calm = observed(tripped, start, 11..=20, false);

        let health = calm.observe(start + Duration::from_secs(21), true);

        assert_eq!(health, Health::Tripped(start + Duration::from_secs(21)));
        assert!(!health.due(start + Duration::from_secs(30)));
        assert!(health.due(start + Duration::from_secs(31)));
    }

    #[test]
    fn after_a_stop_the_next_is_due_ten_seconds_later() {
        let start = Instant::now();
        let tripped = observed(Health::Healthy, start, 0..=10, true);

        let acted = tripped.acted(start + Duration::from_secs(10));
        let health = observed(acted, start, 11..=19, true);

        assert!(!health.due(start + Duration::from_secs(19)));
        assert!(observed(health, start, 20..=20, true).due(start + Duration::from_secs(20)));
    }
}
