use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::encoding::EncodeLabelValue;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::registry::Registry;

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, EncodeLabelValue)]
pub enum Transport {
    Http,
    Tcp,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, EncodeLabelSet)]
struct Labels {
    transport: Transport,
}

pub struct Metrics {
    registry: Registry,
    received: Family<Labels, Counter>,
    rejected: Family<Labels, Counter>,
    requests: Counter,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    #[must_use]
    pub fn new() -> Self {
        let mut registry = Registry::with_prefix("kakitome_receive");
        let received = Family::<Labels, Counter>::default();
        let rejected = Family::<Labels, Counter>::default();
        let requests = Counter::default();
        registry.register("records", "Records with a key, appended to the store", received.clone());
        registry.register("rejected", "Records with no extractable key", rejected.clone());
        registry.register("http_requests", "Ingest requests over HTTP", requests.clone());
        Self {
            registry,
            received,
            rejected,
            requests,
        }
    }

    pub fn received(&self, transport: Transport, n: usize) {
        self.received
            .get_or_create(&Labels { transport })
            .inc_by(u64::try_from(n).unwrap_or(u64::MAX));
    }

    pub fn rejected(&self, transport: Transport, n: u64) {
        if n > 0 {
            self.rejected.get_or_create(&Labels { transport }).inc_by(n);
        }
    }

    pub fn request(&self) {
        self.requests.inc();
    }

    pub fn render(&self) -> Result<String, core::fmt::Error> {
        let mut s = String::new();
        encode(&mut s, &self.registry)?;
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_render_with_labels() {
        let m = Metrics::new();
        m.received(Transport::Http, 3);
        m.received(Transport::Tcp, 2);
        m.rejected(Transport::Http, 1);
        m.rejected(Transport::Tcp, 0);
        m.request();
        let s = m.render().unwrap();
        assert!(s.contains("kakitome_receive_records_total{transport=\"Http\"} 3"), "{s}");
        assert!(s.contains("kakitome_receive_records_total{transport=\"Tcp\"} 2"), "{s}");
        assert!(s.contains("kakitome_receive_rejected_total{transport=\"Http\"} 1"), "{s}");
        assert!(!s.contains("kakitome_receive_rejected_total{transport=\"Tcp\"}"), "{s}");
        assert!(s.contains("kakitome_receive_http_requests_total 1"), "{s}");
    }
}
