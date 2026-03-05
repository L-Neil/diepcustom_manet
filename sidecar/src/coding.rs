use crate::config::NODE_UDP_ADDR;
use rand::rng;
use rlnc::full::{Decoder, Encoder};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;

/// Structure to manage a "Generation" of packets for a specific Hex Cluster.
pub struct ClusterGeneration {
    pub hex_id: u16,
    pub node_id: u16,
    pub packets: Vec<Vec<u8>>,
    pub last_tick: u32,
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

pub struct PeerInfo {
    pub last_seen: Instant,
}

pub struct RLNCEngine {
    pub clusters: HashMap<(u16, u16), ClusterGeneration>,
    pub n_required: usize,
    pub my_node_id: u16,
    pub current_hex_id: u16,
    // hex_id -> { node_id -> PeerInfo }
    pub peers: HashMap<u16, HashMap<u16, PeerInfo>>,
}

impl RLNCEngine {
    pub fn new(n: usize, my_node_id: u16) -> Self {
        Self {
            clusters: HashMap::new(),
            n_required: n,
            my_node_id,
            current_hex_id: 0,
            peers: HashMap::new(),
        }
    }

    /// Check if this node is the leader (CH) for a given hex cluster.
    /// Logic: Smallest NodeID among active peers (seen in last 3s) is the leader.
    pub fn is_leader(&self, hex_id: u16) -> bool {
        let mut min_id = self.my_node_id;

        if let Some(hex_peers) = self.peers.get(&hex_id) {
            for (&peer_id, info) in hex_peers.iter() {
                if info.last_seen.elapsed() < Duration::from_secs(3) && peer_id < min_id {
                    min_id = peer_id;
                }
            }
        }
        self.my_node_id == min_id
    }

    /// Process outgoing data from local Node.js.
    pub async fn process_packet(
        &mut self,
        mesh_socket: &UdpSocket,
        raw_data: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        if raw_data.len() < 8 {
            return Ok(());
        }

        let hex_id = u16::from_le_bytes([raw_data[0], raw_data[1]]);
        let node_id = u16::from_le_bytes([raw_data[2], raw_data[3]]);
        let tick = u32::from_le_bytes([raw_data[4], raw_data[5], raw_data[6], raw_data[7]]);
        let body = &raw_data[8..];

        // Update current location if this packet is from our primary game client
        if node_id == self.my_node_id {
            self.current_hex_id = hex_id;
        }

        // Determine leader status before modifying clusters to avoid borrow checker error
        let is_leader = self.is_leader(hex_id);

        let cluster = self
            .clusters
            .entry((hex_id, node_id))
            .or_insert_with(|| ClusterGeneration::new(hex_id, node_id));

        cluster.is_leader = is_leader;

        if cluster.is_leader {
            cluster.packets.push(body.to_vec());
            if cluster.packets.len() >= self.n_required {
                println!(
                    "[CH] Cluster 0x{:04x} Tick {}: Encoding {} packets...",
                    cluster.hex_id,
                    tick,
                    cluster.packets.len()
                );
                let flat_data: Vec<u8> = cluster.packets.iter().flatten().cloned().collect();
                cluster.packets.clear();

                self.encode_and_broadcast(mesh_socket, &flat_data, hex_id, node_id, tick)
                    .await?;
            }
        } else {
            // FOLLOWER: Forward with same RLNC logic (fragment if needed)
            self.encode_and_broadcast(mesh_socket, body, hex_id, node_id, tick)
                .await?;
        }

        Ok(())
    }

    async fn encode_and_broadcast(
        &self,
        mesh_socket: &UdpSocket,
        data: &[u8],
        hex_id: u16,
        node_id: u16,
        tick: u32,
    ) -> Result<(), Box<dyn std::error::Error>> {
        // Dynamic n: Ensure each piece fits in MTU
        let mut n = self.n_required;
        const MAX_PAYLOAD_SIZE: usize = 1200;
        if data.len() > n * MAX_PAYLOAD_SIZE {
            n = data.len().div_ceil(MAX_PAYLOAD_SIZE);
        }
        if n > 250 {
            n = 250;
        } // GF(2^8) limit
        if n == 0 {
            n = 1;
        }

        let encoder = Encoder::new(data.to_vec(), n)?;

        let coded_packets = {
            let mut rng = rng();
            let mut packets = Vec::new();
            // Send n+1 packets for basic redundancy
            for _ in 0..(n + 1) {
                packets.push(encoder.code(&mut rng));
            }
            packets
        };

        let broadcast_addr: SocketAddr = "255.255.255.255:50002".parse()?;
        for coded_piece in coded_packets {
            let mut mesh_packet = Vec::new();
            // Expanded Header: [HexID(2), NodeID(2), Tick(4), N(2)] = 10 bytes
            mesh_packet.extend_from_slice(&hex_id.to_le_bytes());
            mesh_packet.extend_from_slice(&node_id.to_le_bytes());
            mesh_packet.extend_from_slice(&tick.to_le_bytes());
            mesh_packet.extend_from_slice(&(n as u16).to_le_bytes());
            mesh_packet.extend_from_slice(&coded_piece);

            mesh_socket.send_to(&mesh_packet, broadcast_addr).await?;
        }
        Ok(())
    }

    /// Process an incoming symbol from the Mesh network
    pub async fn process_mesh_symbol(
        &mut self,
        local_socket: &UdpSocket,
        raw_data: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        // Handle HEARTBEAT packet (Magic 0xBBBB + HexID(2) + NodeID(2) = 6 bytes)
        if raw_data.len() == 6 && raw_data[0] == 0xBB && raw_data[1] == 0xBB {
            let hex_id = u16::from_le_bytes([raw_data[2], raw_data[3]]);
            let peer_id = u16::from_le_bytes([raw_data[4], raw_data[5]]);

            let hex_peers = self.peers.entry(hex_id).or_default();
            hex_peers.insert(
                peer_id,
                PeerInfo {
                    last_seen: Instant::now(),
                },
            );
            return Ok(());
        }

        if raw_data.len() < 10 {
            return Ok(());
        }

        let hex_id = u16::from_le_bytes([raw_data[0], raw_data[1]]);
        let node_id = u16::from_le_bytes([raw_data[2], raw_data[3]]);
        let tick = u32::from_le_bytes([raw_data[4], raw_data[5], raw_data[6], raw_data[7]]);
        let n = u16::from_le_bytes([raw_data[8], raw_data[9]]) as usize;
        let coded_piece = &raw_data[10..];

        let cluster = self
            .clusters
            .entry((hex_id, node_id))
            .or_insert_with(|| ClusterGeneration::new(hex_id, node_id));

        // We only decode if we are not the sender (mocking other nodes)
        if node_id != self.my_node_id {
            if tick > cluster.last_tick || cluster.decoder.is_none() {
                cluster.last_tick = tick;
                let piece_len = if coded_piece.len() > n {
                    coded_piece.len() - n
                } else {
                    0
                };
                if piece_len > 0 {
                    cluster.decoder = Some(Decoder::new(piece_len, n)?);
                }
            }

            if let Some(ref mut decoder) = cluster.decoder {
                if decoder.decode(coded_piece).is_ok() && decoder.is_already_decoded() {
                    if let Some(finished_decoder) = cluster.decoder.take() {
                        let restored_data = finished_decoder.get_decoded_data()?;
                        println!(
                            "[CM] Cluster 0x{:04x} Node {} Tick {}: RESTORED!",
                            cluster.hex_id, cluster.node_id, tick
                        );

                        let node_addr: SocketAddr = NODE_UDP_ADDR.parse()?;
                        local_socket.send_to(&restored_data, node_addr).await?;
                    }
                }
            }
        }

        Ok(())
    }
}
