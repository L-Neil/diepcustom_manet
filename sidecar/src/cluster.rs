use rlnc::full::Decoder;

/// Structure to manage a "Generation" of packets for a specific Hex Cluster.
pub struct ClusterGeneration {
    pub packets: Vec<Vec<u8>>,
    pub last_tick: u8,
    pub is_leader: bool,
    pub decoder: Option<Decoder>,
    // Metrics for PLR calculation
    pub received_symbols: usize,
    pub expected_symbols: usize,
}

impl ClusterGeneration {
    pub fn new() -> Self {
        Self {
            packets: Vec::new(),
            last_tick: 0,
            is_leader: false,
            decoder: None,
            received_symbols: 0,
            expected_symbols: 0,
        }
    }
}
