use core::num::NonZeroU32;
use core::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pacer {
    interval: Duration,
    debt_cap: Duration,
    burst: u32,
    next: Duration,
}

impl Pacer {
    #[must_use]
    pub fn new(rate_per_s: NonZeroU32, burst: u32) -> Self {
        let mut p = Self {
            interval: Duration::ZERO,
            debt_cap: Duration::ZERO,
            burst,
            next: Duration::ZERO,
        };
        p.set_rate(rate_per_s);
        p
    }

    pub fn set_rate(&mut self, rate_per_s: NonZeroU32) {
        self.interval = Duration::from_secs(1) / rate_per_s.get();
        self.debt_cap = self.interval.saturating_mul(self.burst);
    }

    #[must_use]
    pub const fn interval(&self) -> Duration {
        self.interval
    }

    pub fn wait(&mut self, now: Duration) -> Duration {
        let floor = now.saturating_sub(self.debt_cap);
        if self.next < floor {
            self.next = floor;
        }
        let wait = self.next.saturating_sub(now);
        self.next += self.interval;
        wait
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nz(n: u32) -> NonZeroU32 {
        NonZeroU32::new(n).unwrap()
    }

    #[test]
    fn steady_rate_spaces_emissions() {
        let mut p = Pacer::new(nz(10), 0);
        assert_eq!(p.wait(Duration::ZERO), Duration::ZERO);
        assert_eq!(p.wait(Duration::ZERO), Duration::from_millis(100));
        assert_eq!(p.wait(Duration::from_millis(100)), Duration::from_millis(100));
    }

    #[test]
    fn burst_caps_catch_up() {
        let mut p = Pacer::new(nz(10), 3);
        assert_eq!(p.wait(Duration::ZERO), Duration::ZERO);
        let late = Duration::from_secs(10);
        let immediate = (0..10).take_while(|_| p.wait(late) == Duration::ZERO).count();
        assert_eq!(immediate, 4);
    }

    #[test]
    fn no_burst_means_no_catch_up() {
        let mut p = Pacer::new(nz(100), 0);
        p.wait(Duration::ZERO);
        let late = Duration::from_secs(1);
        assert_eq!(p.wait(late), Duration::ZERO);
        assert_eq!(p.wait(late), Duration::from_millis(10));
    }

    #[test]
    fn set_rate_changes_the_spacing() {
        let mut p = Pacer::new(nz(10), 0);
        assert_eq!(p.wait(Duration::ZERO), Duration::ZERO);
        p.set_rate(nz(100));
        assert_eq!(p.interval(), Duration::from_millis(10));
        assert_eq!(p.wait(Duration::from_millis(100)), Duration::ZERO);
        assert_eq!(p.wait(Duration::from_millis(100)), Duration::from_millis(10));
    }

    #[test]
    fn long_run_matches_rate() {
        let mut p = Pacer::new(nz(50), 5);
        let mut now = Duration::ZERO;
        for _ in 0..500 {
            now += p.wait(now);
        }
        assert_eq!(now, Duration::from_millis(20 * 499));
    }
}
