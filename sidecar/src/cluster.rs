use rlnc::full::Decoder;

/// Structure to manage a "Generation" of packets for a specific Hex Cluster.
pub struct ClusterGeneration {
    pub hex_id: u16,
    pub node_id: u16,
    pub packets: Vec<Vec<u8>>,
    pub last_tick: u8,
    pub is_leader: bool,
    pub decoder: Option<Decoder>,
}

impl ClusterGeneration {
    pub fn new(hex_id: u16, node_id: u16) -> Self {
        Self {
            hex_id,
            node_id,
            packets: Vec::new(),
            last_tick: 0,
            is_leader: false,
            decoder: None,
        }
    }
}
