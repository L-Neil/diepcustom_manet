mod coding;
mod config;

use crate::coding::RLNCEngine;
use crate::config::*;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 0. Identity Setup
    let my_node_id: u16 = std::env::var("NODE_ID")
        .unwrap_or_else(|_| "1".to_string())
        .parse()
        .unwrap();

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
    println!(" - Node ID: {}", my_node_id);
    println!(" - Local Listener (Node.js): {}", UDP_LISTEN_ADDR);
    println!(" - Mesh Listener (MANET):   0.0.0.0:50002");

    // 2. Initialize Engine (Shared across tasks)
    let engine = Arc::new(Mutex::new(RLNCEngine::new(PIECE_COUNT, my_node_id)));

    // 3. Spawning Async Tasks

    // TASK A: Incoming from local Node.js -> Send to Mesh (Leader role check happens in engine)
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
                if let Err(e) = engine
                    .process_mesh_symbol(&local_socket_b, &buf[..amt])
                    .await
                {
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
                    let node_addr: SocketAddr = NODE_UDP_ADDR.parse().unwrap();
                    let _ = local_socket_c.send_to(b"DECODE_TIMEOUT", &node_addr).await;
                    cluster.packets.clear();
                }
            }
        }
    });

    // TASK D: Periodical Heartbeat (Once per second)
    let mesh_socket_d = Arc::clone(&mesh_socket);
    let engine_d = Arc::clone(&engine);
    let task_heartbeat = tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
        let broadcast_addr: SocketAddr = "255.255.255.255:50002".parse().unwrap();

        loop {
            interval.tick().await;
            let engine = engine_d.lock().await;

            let my_id = engine.my_node_id;
            let my_hex = engine.current_hex_id;

            let mut hb_packet = vec![0xBB, 0xBB];
            hb_packet.extend_from_slice(&my_hex.to_le_bytes());
            hb_packet.extend_from_slice(&my_id.to_le_bytes());

            let _ = mesh_socket_d.send_to(&hb_packet, broadcast_addr).await;
        }
    });

    // Run all tasks
    tokio::try_join!(
        task_local_to_mesh,
        task_mesh_to_local,
        task_maintenance,
        task_heartbeat
    )?;

    Ok(())
}
