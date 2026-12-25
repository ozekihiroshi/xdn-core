// Minimal Windows-side UDP bridge for WSL2 Mirrored Networking local testing.
//
// In WSL2 mirrored mode, Windows -> WSL2 UDP to the shared LAN IP reaches Linux,
// but Linux replies to the same LAN IP loop back inside Linux instead of returning
// to Windows Chrome. Loopback (127.0.0.1) works bidirectionally.
//
// This bridge listens on the Windows LAN IP (10000 / 11000) and forwards each
// client flow over 127.0.0.1 to WSL2 origin-node (20000) and edge-node (21000).
// Not needed on native Linux/EC2/cloud deployments.

import dgram from "node:dgram";

const LAN_IP = process.env.XDN_LAN_IP || "192.168.1.3";

function startBridge(label, listenPort, targetPort) {
  const front = dgram.createSocket("udp4");
  const flows = new Map(); // "ip:port" -> { sock, rinfo, lastSeen }

  front.on("message", (msg, rinfo) => {
    const key = `${rinfo.address}:${rinfo.port}`;
    let flow = flows.get(key);
    if (!flow) {
      const back = dgram.createSocket("udp4");
      back.on("message", (reply) => {
        front.send(reply, rinfo.port, rinfo.address);
      });
      back.bind(0, "127.0.0.1");
      flow = { sock: back, rinfo, lastSeen: Date.now() };
      flows.set(key, flow);
    }
    flow.lastSeen = Date.now();
    flow.sock.send(msg, targetPort, "127.0.0.1");
  });

  // Clean up idle client sockets every 60s
  setInterval(() => {
    const cutoff = Date.now() - 120_000;
    for (const [key, flow] of flows) {
      if (flow.lastSeen < cutoff) {
        flow.sock.close();
        flows.delete(key);
      }
    }
  }, 60_000).unref();

  front.bind(listenPort, LAN_IP, () => {
    console.log(`[win-udp-bridge] ${label}: ${LAN_IP}:${listenPort} <-> 127.0.0.1:${targetPort}`);
  });
}

startBridge("origin-ingest", 10000, 20000);
startBridge("edge-viewer", 11000, 21000);
