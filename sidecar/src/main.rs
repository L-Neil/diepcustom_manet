mod config;
mod coding;

use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use crate::config::*;
use crate::coding::RLNCEngine;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Setup Sockets
    let local_socket = Arc::new(UdpSocket::bind(UDP_LISTEN_ADDR).await?);
    
    // Mesh socket for inter-node communication
    let mesh_socket = Arc::new(UdpSocket::bind("0.0.0.0:50002").await?);
    mesh_socket.set_broadcast(true)?;
    
    // Attempt to increase OS buffer limits (might fail on some systems, ignore if it does)
    let _ = mesh_socket.try_io(tokio::io::Interest::WRITABLE, || {
        // This is a placeholder for platform-specific buffer tuning if needed
        Ok(())
    });

    println!("RLNC Sidecar (Async/MANET implementation) started.");
    println!(" - Local Listener (Node.js): {}", UDP_LISTEN_ADDR);
    println!(" - Mesh Listener (MANET):   0.0.0.0:50002");

    // 2. Initialize Engine (Shared across tasks)
    let engine = Arc::new(Mutex::new(RLNCEngine::new(PIECE_COUNT)));

    // 3. Spawning Async Tasks
    
    // TASK A: Incoming from local Node.js -> Send to Mesh (Leader role)
    let local_socket_a = Arc::clone(&local_socket);
    let mesh_socket_a = Arc::clone(&mesh_socket);
    let engine_a = Arc::clone(&engine);
    let task_local_to_mesh = tokio::spawn(async move {
        let mut buf = [0; BUFFER_SIZE];
        loop {
            if let Ok((amt, _src)) = local_socket_a.recv_from(&mut buf).await {
                let mut engine = engine_a.lock().await;
                if let Err(e) = engine.process_packet(&mesh_socket_a, &buf[..amt]).await {
                    eprintln!("Engine error (Local->Mesh): {:?}", e);
                }
            }
        }
    });

    // TASK B: Incoming from Mesh (other nodes) -> Decrypt and send to local Node.js (Follower role)
    let local_socket_b = Arc::clone(&local_socket);
    let mesh_socket_b = Arc::clone(&mesh_socket);
    let engine_b = Arc::clone(&engine);
    let task_mesh_to_local = tokio::spawn(async move {
        let mut buf = [0; BUFFER_SIZE];
        loop {
            if let Ok((amt, _src)) = mesh_socket_b.recv_from(&mut buf).await {
                let mut engine = engine_b.lock().await;
                // Process mesh symbol and potentially send back to Node.js
                if let Err(e) = engine.process_mesh_symbol(&local_socket_b, &buf[..amt]).await {
                    eprintln!("Engine error (Mesh->Local): {:?}", e);
                }
            }
        }
    });

    // TASK C: Periodical cluster maintenance
    let local_socket_c = Arc::clone(&local_socket);
    let engine_c = Arc::clone(&engine);
    let task_maintenance = tokio::spawn(async move {
        let mut interval = tokio::time::interval(WINDOW_DURATION);
        loop {
            interval.tick().await;
            let mut engine = engine_c.lock().await;
            for cluster in engine.clusters.values_mut() {
                if !cluster.packets.is_empty() {
                    // println!("--- [TIMEOUT] Cluster 0x{:04x} window expired. ---", cluster.hex_id);
                    let node_addr: SocketAddr = NODE_UDP_ADDR.parse().unwrap();
                    let _ = local_socket_c.send_to(b"DECODE_TIMEOUT", &node_addr).await;
                    cluster.packets.clear();
                }
            }
        }
    });

    // Run all tasks
    tokio::try_join!(task_local_to_mesh, task_mesh_to_local, task_maintenance)?;

    Ok(())
}
