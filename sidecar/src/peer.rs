use std::time::Instant;

pub struct PeerInfo {
    pub last_seen: Instant,
    pub reported_loss_rate: f64, // PLR reported by the peer (0.0 - 1.0)
}
