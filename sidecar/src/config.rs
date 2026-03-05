use std::time::Duration;

pub const UDP_LISTEN_ADDR: &str = "127.0.0.1:50000";
pub const NODE_UDP_ADDR: &str = "127.0.0.1:50001";
pub const PIECE_COUNT: usize = 3;
pub const WINDOW_DURATION: Duration = Duration::from_millis(100);
pub const BUFFER_SIZE: usize = 4096;
