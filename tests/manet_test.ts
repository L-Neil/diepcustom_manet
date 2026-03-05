import { getHexID } from "../src/util";
import SidecarClient from "../src/SidecarClient";
import * as dgram from "dgram";

async function runTests() {
    console.log("--- Starting MANET Integration Tests ---");

    // 1. Test getHexID logic
    console.log("\n1. Testing HexID Calculation...");
    const pos1 = { x: 100, y: 100 };
    const pos2 = { x: 110, y: 110 }; // Should be in same hex
    const pos3 = { x: 5000, y: 5000 }; // Should be in different hex

    const hex1 = getHexID(pos1.x, pos1.y);
    const hex2 = getHexID(pos2.x, pos2.y);
    const hex3 = getHexID(pos3.x, pos3.y);

    console.log(`Pos1(${pos1.x},${pos1.y}) -> HexID: ${hex1.toString(16)}`);
    console.log(`Pos2(${pos2.x},${pos2.y}) -> HexID: ${hex2.toString(16)}`);
    console.log(`Pos3(${pos3.x},${pos3.y}) -> HexID: ${hex3.toString(16)}`);

    if (hex1 === hex2) console.log("SUCCESS: Close points share same HexID.");
    else console.error("FAILURE: Close points have different HexID.");

    if (hex1 !== hex3) console.log("SUCCESS: Far points have different HexID.");
    else console.error("FAILURE: Far points share same HexID.");


    // 2. Test Packet Header Formatting
    console.log("\n2. Testing Packet Header Formatting...");
    
    // We'll mock a UDP server to catch the packet
    const mockRustServer = dgram.createSocket("udp4");
    const RUST_PORT = 50000;
    
    return new Promise<void>((resolve) => {
        mockRustServer.on("message", (msg) => {
            console.log(`Received packet from SidecarClient: ${msg.length} bytes`);
            
            const hexID = msg.readUInt16LE(0);
            const nodeID = msg.readUInt16LE(2);
            const tick = msg.readUInt8(4);
            const data = msg.subarray(5);

            console.log(`Parsed Header -> HexID: ${hexID.toString(16)}, NodeID: ${nodeID}, Tick: ${tick}`);
            console.log(`Data Body: ${data.toString()}`);

            // Note: 999 becomes 999 & 0xFF = 231
            if (hexID === 0xABCD && nodeID === 123 && tick === (999 & 0xFF) && data.toString() === "Hello MANET") {
                console.log("SUCCESS: Packet header and body are perfectly formatted!");
            } else {
                console.error("FAILURE: Packet formatting mismatch.");
            }

            mockRustServer.close();
            resolve();
        });

        mockRustServer.bind(RUST_PORT, () => {
            const client = new SidecarClient();
            // Wait a bit for binding
            setTimeout(() => {
                client.sendToRust(Buffer.from("Hello MANET"), 0xABCD, 123, 999);
            }, 100);
        });
    });
}

runTests().then(() => {
    console.log("\n--- Tests Completed ---");
    process.exit(0);
}).catch(err => {
    console.error(err);
    process.exit(1);
});
