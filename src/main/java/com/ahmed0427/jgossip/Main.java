package com.ahmed0427.jgossip;

import com.google.gson.Gson;
import java.net.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.*;
import java.util.Random;

class Constants {
    public static final Duration HEARTBEAT_INTERVAL = Duration.ofMillis(500);
    public static final Duration DEAD_PEER_THRESHOLD = Duration.ofMillis(2500);
    public static final int BUFFER_SIZE = 2048;
}

record Peer(String ip, int port, long lastSeen) {}
record Heartbeat(String senderAddress, List<Peer> knownPeers) {}

class GossipNode {
    private static final Logger logger = Logger.getLogger(GossipNode.class.getName());
    private final Gson gson = new Gson();
    
    private final String localIp;
    private final int localPort;
    private final ConcurrentHashMap<String, Peer> peers = new ConcurrentHashMap<>();
    private final DatagramSocket serverSocket;

    public GossipNode(int port) throws SocketException {
        this.localPort = port;
        this.localIp = "127.0.0.1"; 
        this.serverSocket = new DatagramSocket(port);
        logger.info("Gossip Node initialized on " + localIp + ":" + port);
    }

    public void start(String[] seeds) {
        Thread.ofVirtual().name("receiver").start(this::receiveLoop);
        Thread.ofVirtual().name("heartbeater").start(this::heartbeatLoop);

        for (String seed : seeds) {
            if (seed.isBlank()) continue;
            try {
                String[] parts = seed.split(":");
                sendHeartbeatTo(parts[0], Integer.parseInt(parts[1]));
            } catch (Exception e) {
                logger.warning("Failed to contact seed: " + seed);
            }
        }
    }

    private void heartbeatLoop() {
        while (!serverSocket.isClosed()) {
            try {
                displayPeers();
                for (Peer peer : peers.values()) {
                    sendHeartbeatTo(peer.ip(), peer.port());
                }
                int rand = (int)(Math.random() * 500);
                Thread.sleep(Constants.HEARTBEAT_INTERVAL.toMillis() + rand);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private void sendHeartbeatTo(String ip, int port) {
        try {
            List<Peer> peerList = new ArrayList<>(peers.values());
            String payload = gson.toJson(new Heartbeat(localIp + ":" + localPort, peerList));
            byte[] buffer = payload.getBytes();
            DatagramPacket packet = new DatagramPacket(buffer,
                buffer.length, InetAddress.getByName(ip), port);
            serverSocket.send(packet);
        } catch (Exception e) {
            logger.fine("Could not send heartbeat to " + ip + ":" + port);
        }
    }

    private void receiveLoop() {
        byte[] buffer = new byte[Constants.BUFFER_SIZE];
        logger.info("Listening for heartbeats...");

        while (!serverSocket.isClosed()) {
            try {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                serverSocket.receive(packet);

                String rawJson = new String(packet.getData(), 0, packet.getLength());
                Heartbeat hb = gson.fromJson(rawJson, Heartbeat.class);
                    
                updatePeer(hb.senderAddress());

                for (Peer p : hb.knownPeers()) {
                    String key = p.ip() + ":" + p.port();
                    String localKey = localIp + ":" + localPort;
                    if (!key.equals(localKey) && !this.peers.contains(key)) {
                        peers.put(key, new Peer(p.ip(), p.port(), p.lastSeen()));
                    }
                }
            } catch (Exception e) {
                logger.warning("Error processing incoming packet: " + e.getMessage());
            }
        }
    }

    private void updatePeer(String address) {
        String[] parts = address.split(":");
        String ip = parts[0];
        int port = Integer.parseInt(parts[1]);
        peers.put(address, new Peer(ip, port, System.currentTimeMillis()));
    }

    private void displayPeers() {
        long now = System.currentTimeMillis();
        
        System.out.print("\033[H\033[2J");
        System.out.flush();

        System.out.println("==========================================================");
        System.out.printf("  GOSSIP CLUSTER STATUS | Node: %s:%-5d %n", localIp, localPort);
        System.out.println("==========================================================");
        
        // Column Headers
        System.out.printf("  %-22s | %-15s | %-8s%n", "PEER ADDRESS", "LAST SEEN", "STATUS");
        System.out.println("----------------------------------------------------------");

        if (peers.isEmpty()) {
            System.out.println("  ...");
        } else {
            peers.forEach((key, peer) -> {
                long diff = now - peer.lastSeen();
                boolean isDead = diff > Constants.DEAD_PEER_THRESHOLD.toMillis();
                
                String timeStr = formatDuration(diff);
                
                // Color coding: Red for DEAD, Green for ALIVE
                String statusColor = isDead ? "\u001B[31m" : "\u001B[32m"; 
                String resetColor = "\u001B[0m";
                String status = isDead ? "DEAD" : "ALIVE";

                System.out.printf("  %-22s | %-15s | %s%-8s%s%n", 
                                  key, timeStr, statusColor, status, resetColor);
            });
        }
        System.out.println("==========================================================");
    }

    private String formatDuration(long ms) {
        if (ms < 1000) return ms + "ms ago";
        return String.format("%.2fs ago", ms / 1000.0);
    }
}

public class Main {
    public static void main(String[] args) throws Exception {
        System.setProperty("java.util.logging.SimpleFormatter.format", "[%4$s] %5$s%n");

        int port = Integer.parseInt(System.getProperty("port", "8000"));
        String seedsProp = System.getProperty("seeds", "");
        String[] seeds = seedsProp.isEmpty() ? new String[0] : seedsProp.split(",");

        GossipNode node = new GossipNode(port);
        node.start(seeds);
        
        Thread.currentThread().join();
    }
}
