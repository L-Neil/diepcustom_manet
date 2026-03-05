/*
    DiepCustom - Sidecar Client for MANET / RLNC Integration
*/

import * as dgram from "dgram";
import * as util from "./util";
import GameServer from "./Game";

export default class SidecarClient {
    private socket: dgram.Socket;
    private rustPort: number = 50000;
    private nodePort: number = 50001;
    private localHost: string = "127.0.0.1";
    private game: GameServer | null = null;

    public constructor() {
        this.socket = dgram.createSocket("udp4");

        // Process messages returning from the Rust sidecar
        this.socket.on("message", (msg, rinfo) => {
            this.handleIncomingFromRust(msg);
        });

        this.socket.on("error", (err) => {
            util.log(`SidecarClient UDP Error: ${err.stack}`);
        });

        // Open a port for receiving data from Rust
        this.socket.bind(this.nodePort, this.localHost, () => {
            util.log(`SidecarClient listening for Rust on ${this.localHost}:${this.nodePort}`);
        });
    }

    public setGame(game: GameServer) {
        this.game = game;
    }

    /**
     * Sends game data to the Rust Sidecar with a MANET header.
     * Header (5 bytes): [HexID (2), NodeID (2), Tick (1)]
     */
    public sendToRust(data: Uint8Array, hexID: number, nodeID: number, tick: number) {
        const header = Buffer.alloc(5);
        header.writeUInt16LE(hexID, 0);
        header.writeUInt16LE(nodeID, 2);
        header.writeUInt8(tick & 0xFF, 4); // Use 8-bit for tick

        const packet = Buffer.concat([header, Buffer.from(data)]);

        this.socket.send(packet, this.rustPort, this.localHost, (err) => {
            if (err) util.log(`Failed to send to Rust: ${err}`);
        });
    }
    /**
     * Handles packets received from the Sidecar.
     * Restored data from RLNC is received here.
     */
    private handleIncomingFromRust(msg: Buffer) {
        const str = msg.toString();
        if (str === "DECODE_SUCCESS") {
            return;
        } else if (str === "DECODE_TIMEOUT") {
            // util.warn(`[SidecarClient] RLNC Decode TIMEOUT`);
            return;
        }

        // If it's binary data, it's a restored game packet!
        if (this.game) {
            this.game.receiveP2PPacket(new Uint8Array(msg));
        }
    }
}
