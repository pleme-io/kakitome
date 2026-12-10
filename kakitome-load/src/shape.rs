use std::collections::BTreeMap;

use kakitome::Error;
use kakitome::event::RESERVED_FIELDS;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Variant {
    pub weight: u64,
    pub length: usize,
    #[serde(default)]
    pub fields: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuantilePoint {
    pub q: f64,
    pub value: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Shape {
    #[serde(default = "default_seed")]
    pub seed: u64,
    pub variants: Vec<Variant>,
    #[serde(default)]
    pub length_jitter: usize,
    #[serde(default)]
    pub rate_quantiles: Vec<QuantilePoint>,
}

const fn default_seed() -> u64 {
    1
}

const RATE_STREAM: u64 = 0x5241_5445_5f51_5541;

impl Shape {
    pub fn validate(&self, max_length: usize) -> Result<(), Error> {
        let bad = |m: String| Err(Error::ConfigInvalid(m));
        if self.variants.is_empty() {
            return bad("shape.variants must name at least one variant".into());
        }
        let mut total: u64 = 0;
        for (i, v) in self.variants.iter().enumerate() {
            total = match total.checked_add(v.weight) {
                Some(t) => t,
                None => return bad("shape variant weights overflow".into()),
            };
            if v.length.saturating_add(self.length_jitter) > max_length {
                return bad(format!("shape.variants[{i}].length + length_jitter exceeds 8 MiB"));
            }
            for name in v.fields.keys() {
                if name.is_empty() || RESERVED_FIELDS.contains(&name.as_str()) {
                    return bad(format!("shape.variants[{i}] field `{name}` is empty or reserved"));
                }
            }
        }
        if total == 0 {
            return bad("shape variant weights must not all be zero".into());
        }
        if !self.rate_quantiles.is_empty() {
            if self.rate_quantiles.len() < 2 {
                return bad("shape.rate_quantiles needs at least two points".into());
            }
            let mut prev = -1.0_f64;
            for p in &self.rate_quantiles {
                if !(0.0..=1.0).contains(&p.q) || p.q <= prev {
                    return bad("shape.rate_quantiles q must rise strictly within 0..=1".into());
                }
                if !p.value.is_finite() || p.value < 0.0 {
                    return bad("shape.rate_quantiles values must be finite and not negative".into());
                }
                prev = p.q;
            }
            if self.rate_curve().is_none() {
                return bad("shape.rate_quantiles median must be above zero".into());
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn rate_curve(&self) -> Option<RateCurve> {
        if self.rate_quantiles.len() < 2 {
            return None;
        }
        let points = self.rate_quantiles.clone();
        let median = interpolate(&points, 0.5);
        (median > 0.0).then_some(RateCurve {
            points,
            median,
            rng: SplitMix::new(self.seed ^ RATE_STREAM),
        })
    }

    #[must_use]
    pub fn mixer(&self) -> Mixer<'_> {
        let mut cumulative = Vec::with_capacity(self.variants.len());
        let mut total = 0u64;
        for v in &self.variants {
            total = total.saturating_add(v.weight);
            cumulative.push(total);
        }
        Mixer {
            shape: self,
            cumulative,
            total,
            rng: SplitMix::new(self.seed),
        }
    }
}

fn interpolate(points: &[QuantilePoint], u: f64) -> f64 {
    let (Some(first), Some(last)) = (points.first(), points.last()) else {
        return 0.0;
    };
    if u <= first.q {
        return first.value;
    }
    for w in points.windows(2) {
        let (a, b) = (w[0], w[1]);
        if u <= b.q {
            let f = (u - a.q) / (b.q - a.q);
            return a.value + f * (b.value - a.value);
        }
    }
    last.value
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SplitMix(u64);

impl SplitMix {
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub const fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    pub const fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next_u64() % n }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RateCurve {
    points: Vec<QuantilePoint>,
    median: f64,
    rng: SplitMix,
}

impl RateCurve {
    #[must_use]
    pub fn factor_at(&self, u: f64) -> f64 {
        interpolate(&self.points, u) / self.median
    }

    pub fn next_factor(&mut self) -> f64 {
        let u = self.rng.unit();
        self.factor_at(u)
    }

    #[must_use]
    pub fn rate(base: u32, factor: f64) -> u32 {
        let r = (f64::from(base) * factor).round();
        if r < 1.0 {
            1
        } else if r >= f64::from(u32::MAX) {
            u32::MAX
        } else {
            r as u32
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pick<'a> {
    pub fields: &'a BTreeMap<String, String>,
    pub length: usize,
}

pub struct Mixer<'a> {
    shape: &'a Shape,
    cumulative: Vec<u64>,
    total: u64,
    rng: SplitMix,
}

impl<'a> Mixer<'a> {
    pub fn pick(&mut self) -> Option<Pick<'a>> {
        let r = self.rng.below(self.total);
        let i = self.cumulative.partition_point(|c| *c <= r);
        let v = self.shape.variants.get(i)?;
        let j = self.shape.length_jitter;
        let length = if j == 0 {
            v.length
        } else {
            let span = u64::try_from(j).unwrap_or(u64::MAX).saturating_mul(2).saturating_add(1);
            let off = usize::try_from(self.rng.below(span)).unwrap_or(0);
            v.length.saturating_add(off).saturating_sub(j)
        };
        Some(Pick {
            fields: &v.fields,
            length,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(v: serde_json::Value) -> Shape {
        serde_json::from_value(v).unwrap()
    }

    fn mix() -> Shape {
        shape(serde_json::json!({
            "seed": 7,
            "length_jitter": 10,
            "variants": [
                {"weight": 3, "length": 400, "fields": {"action": "read"}},
                {"weight": 1, "length": 900, "fields": {"action": "write"}}
            ],
            "rate_quantiles": [
                {"q": 0.0, "value": 50},
                {"q": 0.5, "value": 100},
                {"q": 1.0, "value": 400}
            ]
        }))
    }

    #[test]
    fn mix_follows_the_weights_and_jitter_bounds_the_length() {
        let s = mix();
        s.validate(8 << 20).unwrap();
        let mut m = s.mixer();
        let picks: Vec<Pick<'_>> = (0..8_000).map(|_| m.pick().unwrap()).collect();
        let reads = picks.iter().filter(|p| p.fields["action"] == "read").count();
        assert!((5_700..=6_300).contains(&reads), "{reads}");
        for p in &picks {
            let base = if p.fields["action"] == "read" { 400 } else { 900 };
            assert!(p.length + 10 >= base && p.length <= base + 10, "{}", p.length);
        }
        assert!(picks.iter().any(|p| p.length != 400 && p.length != 900));
    }

    #[test]
    fn the_seed_fixes_the_sequence() {
        let s = mix();
        let a: Vec<usize> = { let mut m = s.mixer(); (0..50).map(|_| m.pick().unwrap().length).collect() };
        let b: Vec<usize> = { let mut m = s.mixer(); (0..50).map(|_| m.pick().unwrap().length).collect() };
        assert_eq!(a, b);
        let other = Shape { seed: 8, ..s };
        let c: Vec<usize> = { let mut m = other.mixer(); (0..50).map(|_| m.pick().unwrap().length).collect() };
        assert_ne!(a, c);
    }

    #[test]
    fn rate_factor_is_relative_to_the_median() {
        let s = mix();
        let mut c = s.rate_curve().unwrap();
        assert!((c.factor_at(0.5) - 1.0).abs() < 1e-9);
        assert!((c.factor_at(0.0) - 0.5).abs() < 1e-9);
        assert!((c.factor_at(1.0) - 4.0).abs() < 1e-9);
        assert!((c.factor_at(0.75) - 2.5).abs() < 1e-9);
        let draws: Vec<f64> = (0..2_000).map(|_| c.next_factor()).collect();
        assert!(draws.iter().all(|f| (0.5..=4.0).contains(f)));
        let above = draws.iter().filter(|f| **f > 1.0).count();
        assert!((900..=1_100).contains(&above), "{above}");
        assert_eq!(RateCurve::rate(100, 2.5), 250);
        assert_eq!(RateCurve::rate(100, 0.0), 1);
    }

    #[test]
    fn refusals() {
        let one = serde_json::json!([{"weight": 1, "length": 10}]);
        let q = |pts: serde_json::Value| serde_json::json!({"variants": one, "rate_quantiles": pts});
        for bad in [
            serde_json::json!({"variants": []}),
            serde_json::json!({"variants": [{"weight": 0, "length": 10}]}),
            serde_json::json!({"variants": [{"weight": 1, "length": 10, "fields": {"msg_id": "x"}}]}),
            serde_json::json!({"variants": [{"weight": 1, "length": 10, "fields": {"": "x"}}]}),
            serde_json::json!({"variants": [{"weight": 1, "length": 99_999_999}]}),
            q(serde_json::json!([{"q": 0.5, "value": 1}])),
            q(serde_json::json!([{"q": 0.5, "value": 1}, {"q": 0.4, "value": 2}])),
            q(serde_json::json!([{"q": 0.0, "value": 0}, {"q": 1.0, "value": 0}])),
            q(serde_json::json!([{"q": 0.0, "value": -1}, {"q": 1.0, "value": 2}])),
        ] {
            let text = bad.to_string();
            assert!(shape(bad).validate(8 << 20).is_err(), "accepted {text}");
        }
    }
}
