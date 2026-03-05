use rlnc::full::{Encoder, Decoder};
use rand::rng;
use tokio::net::UdpSocket;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Instant, Duration};

use crate::config::NODE_UDP_ADDR;
use crate::protocol::{MeshMetadata, is_newer_tick};
use crate::peer::PeerInfo;
use crate::cluster::ClusterGeneration;

pub struct RLNCEngine {
    pub clusters: HashMap<(u16, u16), ClusterGeneration>,
    pub n_required: usize,
    pub my_node_id: u16,
    pub current_hex_id: u16,
    // hex_id -> { node_id -> PeerInfo }
    pub peers: HashMap<u16, HashMap<u16, PeerInfo>>,
    pub my_loss_rate: f64, // Local EMA of packet loss rate
}

impl RLNCEngine {
    pub fn new(n: usize, my_node_id: u16) -> Self {
        Self {
            clusters: HashMap::new(),
            n_required: n,
            my_node_id,
            current_hex_id: 0,
            peers: HashMap::new(),
            my_loss_rate: 0.0,
        }
    }

    /// Check if this node is the leader (CH) for a given hex cluster.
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

    /// Force encode and broadcast current buffered packets.
    pub async fn flush_cluster(&mut self, mesh_socket: &UdpSocket, hex_id: u16, node_id: u16) -> Result<(), Box<dyn std::error::Error>> {
        let (flat_data, packet_count, tick) = {
            let cluster = match self.clusters.get_mut(&(hex_id, node_id)) {
                Some(c) => c,
                None => return Ok(()),
            };
            if cluster.packets.is_empty() { return Ok(()); }
            
            let flat: Vec<u8> = cluster.packets.iter().flatten().cloned().collect();
            let count = cluster.packets.len();
            let tick = cluster.last_tick;
            
            cluster.packets.clear();
            (flat, count, tick)
        };

        // Find the worst reported loss rate among active peers in this cluster
        let mut max_loss_rate = 0.0;
        if let Some(hex_peers) = self.peers.get(&hex_id) {
            for info in hex_peers.values() {
                if info.last_seen.elapsed() < Duration::from_secs(3) && info.reported_loss_rate > max_loss_rate {
                    max_loss_rate = info.reported_loss_rate;
                }
            }
        }

        let meta = MeshMetadata {
            hex_id,
            node_id,
            tick,
            n: packet_count,
            loss_rate: max_loss_rate,
        };
        self.encode_and_broadcast(mesh_socket, &flat_data, meta).await
    }

    /// Process outgoing data from local Node.js.
    pub async fn process_packet(&mut self, mesh_socket: &UdpSocket, raw_data: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
        if raw_data.len() < 5 { return Ok(()); }

        let hex_id = u16::from_le_bytes([raw_data[0], raw_data[1]]);
        let node_id = u16::from_le_bytes([raw_data[2], raw_data[3]]);
        let tick = raw_data[4];
        let body = &raw_data[5..];

        if node_id == self.my_node_id {
            self.current_hex_id = hex_id;
        }

        let is_leader = self.is_leader(hex_id);
        let cluster = self.clusters.entry((hex_id, node_id)).or_insert_with(ClusterGeneration::new);
        
        cluster.is_leader = is_leader;
        cluster.last_tick = tick;

        if cluster.is_leader {
            cluster.packets.push(body.to_vec());
            
            let active_peers = self.peers.get(&hex_id).map_or(1, |p| p.len());
            let dynamic_n = active_peers.clamp(1, self.n_required);

            if cluster.packets.len() >= dynamic_n {
                self.flush_cluster(mesh_socket, hex_id, node_id).await?;
            }
        } else {
            let meta = MeshMetadata {
                hex_id,
                node_id,
                tick,
                n: 1,
                loss_rate: 0.0,
            };
            self.encode_and_broadcast(mesh_socket, body, meta).await?;
        }

        Ok(())
    }

    async fn encode_and_broadcast(
        &self, 
        mesh_socket: &UdpSocket, 
        data: &[u8], 
        meta: MeshMetadata,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut n = meta.n;
        const MAX_PAYLOAD_SIZE: usize = 1200;
        if data.len() > n * MAX_PAYLOAD_SIZE {
            n = data.len().div_ceil(MAX_PAYLOAD_SIZE);
        }
        if n > 250 { n = 250; }
        if n == 0 { n = 1; }

        let encoder = Encoder::new(data.to_vec(), n)?;
        
        // Dynamic redundancy k: based on PLR
        let safe_loss_rate = meta.loss_rate.clamp(0.0, 0.8);
        let required_sent = (n as f64 / (1.0 - safe_loss_rate)).ceil() as usize;
        let mut k = required_sent.saturating_sub(n);
        k += 1; 

        let total_packets = (n + k).min(250);

        let coded_packets = {
            let mut rng = rng();
            let mut packets = Vec::new();
            for _ in 0..total_packets {
                packets.push(encoder.code(&mut rng));
            }
            packets
        };

        let broadcast_addr: SocketAddr = "255.255.255.255:50002".parse()?;
        for coded_piece in coded_packets {
            let mut mesh_packet = Vec::new();
            // Expanded Mesh Header (7 bytes): [HexID(2), NodeID(2), Tick(1), N(1), Total(1)]
            mesh_packet.extend_from_slice(&meta.hex_id.to_le_bytes());
            mesh_packet.extend_from_slice(&meta.node_id.to_le_bytes());
            mesh_packet.push(meta.tick);
            mesh_packet.push(n as u8);
            mesh_packet.push(total_packets as u8);
            mesh_packet.extend_from_slice(&coded_piece);
            
            mesh_socket.send_to(&mesh_packet, broadcast_addr).await?;
        }
        Ok(())
    }

    pub async fn process_mesh_symbol(&mut self, local_socket: &UdpSocket, raw_data: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
        // HEARTBEAT processing (7 bytes: Magic(2) + HexID(2) + NodeID(2) + LossRate(1))
        if raw_data.len() >= 7 && raw_data[0] == 0xBB && raw_data[1] == 0xBB {
            let hex_id = u16::from_le_bytes([raw_data[2], raw_data[3]]);
            let peer_id = u16::from_le_bytes([raw_data[4], raw_data[5]]);
            let loss_rate = raw_data[6] as f64 / 255.0;
            
            let hex_peers = self.peers.entry(hex_id).or_default();
            hex_peers.insert(peer_id, PeerInfo { 
                last_seen: Instant::now(),
                reported_loss_rate: loss_rate,
            });
            return Ok(());
        }

        // Mesh Header (7 bytes)
        if raw_data.len() < 7 { return Ok(()); }

        let hex_id = u16::from_le_bytes([raw_data[0], raw_data[1]]);
        let node_id = u16::from_le_bytes([raw_data[2], raw_data[3]]);
        let tick = raw_data[4];
        let n = raw_data[5] as usize;
        let total_packets = raw_data[6] as usize;
        let coded_piece = &raw_data[7..];

        let cluster = self.clusters.entry((hex_id, node_id)).or_insert_with(ClusterGeneration::new);
        
        if node_id != self.my_node_id {
            if is_newer_tick(tick, cluster.last_tick) || cluster.decoder.is_none() {
                // Calculate loss from previous tick
                if cluster.expected_symbols > 0 {
                    let loss = 1.0 - (cluster.received_symbols as f64 / cluster.expected_symbols as f64);
                    let loss = loss.clamp(0.0, 1.0);
                    // EMA (Exponential Moving Average) smoothing
                    self.my_loss_rate = self.my_loss_rate * 0.8 + loss * 0.2;
                }

                cluster.last_tick = tick;
                cluster.received_symbols = 0;
                cluster.expected_symbols = total_packets;

                let piece_len = if coded_piece.len() > n { coded_piece.len() - n } else { 0 };
                if piece_len > 0 {
                    cluster.decoder = Some(Decoder::new(piece_len, n)?);
                }
            }

            cluster.received_symbols += 1;

            if let Some(ref mut decoder) = cluster.decoder {
                if decoder.decode(coded_piece).is_ok() && decoder.is_already_decoded() {
                    if let Some(finished_decoder) = cluster.decoder.take() {
                        let restored_data = finished_decoder.get_decoded_data()?;
                        let node_addr: SocketAddr = NODE_UDP_ADDR.parse()?;
                        local_socket.send_to(&restored_data, node_addr).await?;
                    }
                }
            }
        }
        
        Ok(())
    }
}
