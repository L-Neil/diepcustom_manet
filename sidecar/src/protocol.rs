/// Metadata for mesh packets to reduce function argument count.
pub struct MeshMetadata {
    pub hex_id: u16,
    pub node_id: u16,
    pub tick: u8,
    pub n: usize,
    pub loss_rate: f64,
}

/// Tick comparison function with wrap-around support.
/// Assumes that a difference of less than 128 means the tick is "newer".
pub fn is_newer_tick(new_tick: u8, old_tick: u8) -> bool {
    new_tick.wrapping_sub(old_tick) < 128
}
