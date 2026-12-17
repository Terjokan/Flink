use akd::{DomainLabel, ExperimentalConfiguration};

/// Domain separation label for every hash akd computes in the Flink registry.
#[derive(Clone)]
pub struct FlinkAkdLabel;

impl DomainLabel for FlinkAkdLabel {
    fn domain_label() -> &'static [u8] {
        b"flink/v1/registry-akd"
    }
}

/// The akd tree configuration of the Flink registry (D-035).
pub type FlinkAkdConfig = ExperimentalConfiguration<FlinkAkdLabel>;
