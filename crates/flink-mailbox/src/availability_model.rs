/// How a node estimates when it is online. The table is the only implementation in this build;
/// the trait exists so a learned model can replace it later (spec section 4).
pub trait AvailabilityModel {
    /// Records whether the node was online during the hour containing `unix_secs`.
    fn observe(&mut self, unix_secs: u64, online: bool);
    /// Probability of being online in the hour-of-week bucket 0..168.
    fn online_probability(&self, hour_of_week: usize) -> f64;
    /// The coarse level 0..3 that is published. The table itself is never published.
    fn level(&self) -> u8;
}
