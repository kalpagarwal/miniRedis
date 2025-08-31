const EventEmitter = require('events');
const net = require('net');
const { v4: uuidv4 } = require('uuid');
const SlotManager = require('./slot-manager');

/**
 * Cluster Manager - Handles node discovery, gossip protocol, and cluster membership
 */
class ClusterManager extends EventEmitter {
    constructor(nodeId, port, config = {}) {
        super();
        
        this.nodeId = nodeId || uuidv4();
        this.port = port;
        this.host = config.host || 'localhost';
        this.clusterPort = config.clusterPort || (port + 10000);
        
        // Cluster state
        this.nodes = new Map(); // nodeId -> node info
        this.slotManager = new SlotManager();
        this.isClusterEnabled = config.cluster !== false;
        this.seedNodes = config.seedNodes || [];
        
        // Node state
        this.state = 'disconnected'; // disconnected, joining, active, failing
        this.lastSeen = new Map(); // nodeId -> timestamp
        this.gossipInterval = config.gossipInterval || 1000;
        this.failureTimeout = config.failureTimeout || 5000;
        this.maxGossipPeers = config.maxGossipPeers || 3;
        
        // Network
        this.clusterServer = null;
        this.connections = new Map(); // nodeId -> connection
        
        this.setupClusterServer();
        this.startGossipProtocol();
    }

    // Initialize cluster server for inter-node communication
    setupClusterServer() {
        this.clusterServer = net.createServer((socket) => {
            socket.setEncoding('utf8');
            let buffer = '';
            
            socket.on('data', (data) => {
                buffer += data;
                const messages = buffer.split('\n');
                buffer = messages.pop(); // Keep incomplete message
                
                for (const message of messages) {
                    if (message.trim()) {
                        this.handleClusterMessage(socket, JSON.parse(message));
                    }
                }
            });
            
            socket.on('error', (error) => {
                console.error('Cluster socket error:', error);
            });
            
            socket.on('close', () => {
                // Remove connection from tracking
                for (const [nodeId, conn] of this.connections) {
                    if (conn === socket) {
                        this.connections.delete(nodeId);
                        break;
                    }
                }
            });
        });
        
        this.clusterServer.listen(this.clusterPort, this.host, () => {
            console.log(`Cluster server listening on ${this.host}:${this.clusterPort}`);
        });
    }

    // Start the cluster and join existing nodes
    async start() {
        if (!this.isClusterEnabled) {
            this.state = 'active';
            this.slotManager.addNode(this.nodeId, {
                host: this.host,
                port: this.port
            });
            // Auto-assign all slots to single node
            this.slotManager.assignSlots(this.nodeId, 0, 16383);
            return;
        }

        // Add self to cluster
        this.addNode({
            id: this.nodeId,
            host: this.host,
            port: this.port,
            clusterPort: this.clusterPort,
            state: 'active',
            lastSeen: Date.now()
        });

        // Join existing cluster if seed nodes provided
        if (this.seedNodes.length > 0) {
            await this.joinCluster();
        }

        this.state = 'active';
        console.log(`Node ${this.nodeId} started in cluster mode`);
    }

    // Join an existing cluster
    async joinCluster() {
        this.state = 'joining';
        
        for (const seedNode of this.seedNodes) {
            try {
                await this.connectToNode(seedNode);
                await this.sendJoinRequest(seedNode);
                console.log(`Successfully joined cluster via ${seedNode.host}:${seedNode.port}`);
                break;
            } catch (error) {
                console.error(`Failed to join via ${seedNode.host}:${seedNode.port}:`, error.message);
            }
        }
    }

    // Connect to a cluster node
    async connectToNode(nodeInfo) {
        return new Promise((resolve, reject) => {
            const socket = net.createConnection(nodeInfo.clusterPort, nodeInfo.host);
            
            socket.setEncoding('utf8');
            let buffer = '';
            
            socket.on('connect', () => {
                this.connections.set(nodeInfo.id || `${nodeInfo.host}:${nodeInfo.port}`, socket);
                resolve(socket);
            });
            
            socket.on('data', (data) => {
                buffer += data;
                const messages = buffer.split('\n');
                buffer = messages.pop();
                
                for (const message of messages) {
                    if (message.trim()) {
                        this.handleClusterMessage(socket, JSON.parse(message));
                    }
                }
            });
            
            socket.on('error', reject);
        });
    }

    // Send join request to a seed node
    async sendJoinRequest(seedNode) {
        const message = {
            type: 'JOIN_REQUEST',
            nodeId: this.nodeId,
            nodeInfo: {
                id: this.nodeId,
                host: this.host,
                port: this.port,
                clusterPort: this.clusterPort,
                state: 'joining',
                lastSeen: Date.now()
            }
        };
        
        const connection = this.connections.get(seedNode.id || `${seedNode.host}:${seedNode.port}`);
        if (connection) {
            connection.write(JSON.stringify(message) + '\n');
        }
    }

    // Handle incoming cluster messages
    handleClusterMessage(socket, message) {
        switch (message.type) {
            case 'JOIN_REQUEST':
                this.handleJoinRequest(socket, message);
                break;
            case 'JOIN_RESPONSE':
                this.handleJoinResponse(message);
                break;
            case 'GOSSIP':
                this.handleGossip(message);
                break;
            case 'HEARTBEAT':
                this.handleHeartbeat(message);
                break;
            case 'FAILOVER':
                this.handleFailover(message);
                break;
            case 'NODE_LEFT':
                this.handleNodeLeft(message);
                break;
            default:
                console.warn('Unknown cluster message type:', message.type);
        }
    }

    // Handle join requests from new nodes
    handleJoinRequest(socket, message) {
        const { nodeId, nodeInfo } = message;
        
        // Add the new node
        this.addNode(nodeInfo);
        
        // Send current cluster state
        const response = {
            type: 'JOIN_RESPONSE',
            success: true,
            nodes: Array.from(this.nodes.values())
        };
        
        socket.write(JSON.stringify(response) + '\n');
        
        // Gossip the new node to other cluster members
        this.gossipNodeJoin(nodeInfo);
        
        console.log(`Node ${nodeId} joined the cluster`);
    }

    // Handle join response
    handleJoinResponse(message) {
        if (message.success) {
            // Update cluster state with received nodes
            for (const nodeInfo of message.nodes) {
                if (nodeInfo.id !== this.nodeId) {
                    this.addNode(nodeInfo);
                }
            }
            
            this.state = 'active';
            console.log('Successfully joined cluster');
        }
    }

    // Handle gossip messages
    handleGossip(message) {
        const { nodes, senderId } = message;
        
        // Update last seen for sender
        this.updateLastSeen(senderId);
        
        // Process node updates
        for (const nodeInfo of nodes) {
            if (nodeInfo.id !== this.nodeId) {
                this.addNode(nodeInfo);
            }
        }
    }

    // Handle heartbeat messages
    handleHeartbeat(message) {
        this.updateLastSeen(message.nodeId);
    }

    // Handle failover messages
    handleFailover(message) {
        const { failedNodeId, newMasterNodeId } = message;
        
        if (this.nodes.has(failedNodeId)) {
            this.removeNode(failedNodeId);
        }
        
        this.emit('failover', { failedNodeId, newMasterNodeId });
    }

    // Handle node left messages
    handleNodeLeft(message) {
        const { nodeId } = message;
        this.removeNode(nodeId);
    }

    // Add a node to the cluster
    addNode(nodeInfo) {
        const existingNode = this.nodes.get(nodeInfo.id);
        
        if (!existingNode || existingNode.lastSeen < nodeInfo.lastSeen) {
            this.nodes.set(nodeInfo.id, { ...nodeInfo, lastSeen: Date.now() });
            this.slotManager.addNode(nodeInfo.id, {
                host: nodeInfo.host,
                port: nodeInfo.port
            });
            this.lastSeen.set(nodeInfo.id, Date.now());
            
            // Auto-distribute slots if this is a new node joining
            if (this.slotManager.getUnassignedSlots().length > 0) {
                this.slotManager.autoDistributeSlots();
            }
            
            this.emit('nodeJoined', nodeInfo);
            console.log(`Node added to cluster: ${nodeInfo.id} (${nodeInfo.host}:${nodeInfo.port})`);
        }
    }

    // Remove a node from the cluster
    removeNode(nodeId) {
        if (this.nodes.has(nodeId)) {
            const nodeInfo = this.nodes.get(nodeId);
            this.nodes.delete(nodeId);
            this.slotManager.removeNode(nodeId);
            this.lastSeen.delete(nodeId);
            this.connections.delete(nodeId);
            
            // Redistribute slots among remaining nodes
            if (this.nodes.size > 0) {
                this.slotManager.autoDistributeSlots();
            }
            
            this.emit('nodeLeft', nodeInfo);
            console.log(`Node removed from cluster: ${nodeId}`);
        }
    }

    // Update last seen timestamp for a node
    updateLastSeen(nodeId) {
        if (this.nodes.has(nodeId)) {
            this.lastSeen.set(nodeId, Date.now());
            const nodeInfo = this.nodes.get(nodeId);
            nodeInfo.lastSeen = Date.now();
        }
    }

    // Start gossip protocol
    startGossipProtocol() {
        setInterval(() => {
            this.performGossip();
            this.checkNodeHealth();
        }, this.gossipInterval);
    }

    // Perform gossip with random peers
    async performGossip() {
        if (this.nodes.size <= 1) return;
        
        const otherNodes = Array.from(this.nodes.values()).filter(node => node.id !== this.nodeId);
        if (otherNodes.length === 0) return;
        
        // Select random peers for gossip
        const peersToGossip = this.selectGossipPeers(otherNodes);
        
        const gossipMessage = {
            type: 'GOSSIP',
            senderId: this.nodeId,
            timestamp: Date.now(),
            nodes: Array.from(this.nodes.values())
        };
        
        for (const peer of peersToGossip) {
            try {
                await this.sendMessage(peer.id, gossipMessage);
            } catch (error) {
                console.error(`Failed to gossip with ${peer.id}:`, error.message);
            }
        }
    }

    // Select peers for gossip
    selectGossipPeers(otherNodes) {
        const count = Math.min(this.maxGossipPeers, otherNodes.length);
        const selected = [];
        const shuffled = [...otherNodes].sort(() => Math.random() - 0.5);
        
        for (let i = 0; i < count; i++) {
            selected.push(shuffled[i]);
        }
        
        return selected;
    }

    // Check health of cluster nodes
    checkNodeHealth() {
        const now = Date.now();
        const failedNodes = [];
        
        for (const [nodeId, lastSeen] of this.lastSeen) {
            if (nodeId !== this.nodeId && (now - lastSeen) > this.failureTimeout) {
                failedNodes.push(nodeId);
            }
        }
        
        for (const nodeId of failedNodes) {
            console.log(`Node ${nodeId} appears to have failed`);
            this.handleNodeFailure(nodeId);
        }
    }

    // Handle node failure
    handleNodeFailure(nodeId) {
        this.removeNode(nodeId);
        
        // Notify other nodes about the failure
        const failureMessage = {
            type: 'NODE_LEFT',
            nodeId: nodeId,
            timestamp: Date.now(),
            reporterId: this.nodeId
        };
        
        this.broadcastMessage(failureMessage);
        this.emit('nodeFailure', { nodeId });
    }

    // Send message to a specific node
    async sendMessage(nodeId, message) {
        const nodeInfo = this.nodes.get(nodeId);
        if (!nodeInfo) {
            throw new Error(`Node ${nodeId} not found in cluster`);
        }
        
        let connection = this.connections.get(nodeId);
        
        if (!connection || connection.destroyed) {
            // Establish new connection
            connection = await this.connectToNode(nodeInfo);
            this.connections.set(nodeId, connection);
        }
        
        connection.write(JSON.stringify(message) + '\n');
    }

    // Broadcast message to all nodes
    async broadcastMessage(message) {
        const otherNodes = Array.from(this.nodes.keys()).filter(id => id !== this.nodeId);
        
        const promises = otherNodes.map(async (nodeId) => {
            try {
                await this.sendMessage(nodeId, message);
            } catch (error) {
                console.error(`Failed to send message to ${nodeId}:`, error.message);
            }
        });
        
        await Promise.allSettled(promises);
    }

    // Gossip new node join to cluster
    gossipNodeJoin(nodeInfo) {
        const message = {
            type: 'GOSSIP',
            senderId: this.nodeId,
            timestamp: Date.now(),
            nodes: [nodeInfo]
        };
        
        this.broadcastMessage(message);
    }

    // Check if this node is responsible for a key
    isResponsibleForKey(key) {
        const responsibleNode = this.slotManager.getNodeForKey(key);
        return responsibleNode === this.nodeId;
    }

    // Route command to responsible node
    async routeCommand(command, key) {
        const slot = this.slotManager.keyToSlot(key);
        const responsibleNode = this.slotManager.getNodeForSlot(slot);
        
        if (responsibleNode === this.nodeId) {
            throw new Error('Command should be handled locally');
        }
        
        const nodeInfo = this.nodes.get(responsibleNode);
        if (!nodeInfo) {
            throw new Error(`Responsible node ${responsibleNode} not found`);
        }
        
        // For now, return a redirect response (like Redis MOVED)
        return {
            error: 'MOVED',
            slot: slot,
            host: nodeInfo.host,
            port: nodeInfo.port
        };
    }

    // Get cluster information
    getClusterInfo() {
        return {
            cluster_state: this.state,
            cluster_slots_assigned: 16384,
            cluster_slots_ok: 16384,
            cluster_slots_pfail: 0,
            cluster_slots_fail: 0,
            cluster_known_nodes: this.nodes.size,
            cluster_size: this.nodes.size,
            cluster_current_epoch: Date.now(),
            cluster_my_epoch: Date.now()
        };
    }

    // Get cluster nodes information
    getNodes() {
        const result = [];
        
        for (const nodeInfo of this.nodes.values()) {
            const isSelf = nodeInfo.id === this.nodeId;
            const nodeSlots = this.slotManager.getSlotsForNode(nodeInfo.id);
            const slotRanges = this.formatSlotRanges(nodeSlots);
            
            result.push({
                id: nodeInfo.id,
                address: `${nodeInfo.host}:${nodeInfo.port}@${nodeInfo.clusterPort}`,
                flags: isSelf ? ['myself', 'master'] : ['master'],
                master: nodeInfo.id,
                ping_sent: 0,
                pong_recv: nodeInfo.lastSeen,
                config_epoch: this.slotManager.configEpoch,
                link_state: 'connected',
                slots: slotRanges
            });
        }
        
        return result;
    }
    
    // Format slots into ranges for display
    formatSlotRanges(slots) {
        if (!slots || slots.size === 0) return '';
        
        const sortedSlots = Array.from(slots).sort((a, b) => a - b);
        const ranges = [];
        let start = sortedSlots[0];
        let end = sortedSlots[0];
        
        for (let i = 1; i < sortedSlots.length; i++) {
            if (sortedSlots[i] === end + 1) {
                end = sortedSlots[i];
            } else {
                ranges.push(start === end ? `${start}` : `${start}-${end}`);
                start = end = sortedSlots[i];
            }
        }
        
        ranges.push(start === end ? `${start}` : `${start}-${end}`);
        return ranges.join(',');
    }

    // Get slot assignments
    getSlots() {
        return this.slotManager.getClusterSlots();
    }

    // Get key slot
    getKeySlot(key) {
        return this.slotManager.keyToSlot(key);
    }

    // Get cluster statistics
    getStats() {
        return {
            nodeId: this.nodeId,
            state: this.state,
            totalNodes: this.nodes.size,
            activeNodes: Array.from(this.nodes.values()).filter(n => n.state === 'active').length,
            slotStats: this.slotManager.getStats(),
            connections: this.connections.size
        };
    }

    // Leave the cluster gracefully
    async leave() {
        if (this.state === 'disconnected') return;
        
        const leaveMessage = {
            type: 'NODE_LEFT',
            nodeId: this.nodeId,
            timestamp: Date.now()
        };
        
        await this.broadcastMessage(leaveMessage);
        
        // Close all connections
        for (const connection of this.connections.values()) {
            connection.destroy();
        }
        this.connections.clear();
        
        // Close cluster server
        if (this.clusterServer) {
            this.clusterServer.close();
        }
        
        this.state = 'disconnected';
        console.log(`Node ${this.nodeId} left the cluster`);
    }

    // Get healthy nodes for replication
    getHealthyNodes(excludeNodeId = null) {
        const now = Date.now();
        return Array.from(this.nodes.values()).filter(node => {
            return node.id !== excludeNodeId &&
                   node.id !== this.nodeId &&
                   node.state === 'active' &&
                   (now - node.lastSeen) < this.failureTimeout;
        });
    }

    // Get replication nodes for a key
    getReplicationNodes(key, replicationFactor = 2) {
        // In slot-based system, use the slot owner and additional nodes
        const slot = this.slotManager.keyToSlot(key);
        const primaryNode = this.slotManager.getNodeForSlot(slot);
        const allNodes = Array.from(this.nodes.keys());
        
        // Filter out primary node and self, then take replicationFactor nodes
        return allNodes
            .filter(nodeId => nodeId !== primaryNode && nodeId !== this.nodeId)
            .slice(0, replicationFactor);
    }

    // Handle cluster topology changes
    onTopologyChange(callback) {
        this.on('nodeJoined', callback);
        this.on('nodeLeft', callback);
        this.on('nodeFailure', callback);
    }

    // Manual node addition for testing
    addNodeManually(nodeInfo) {
        this.addNode(nodeInfo);
    }

    // Get node by ID
    getNodeById(nodeId) {
        return this.nodes.get(nodeId);
    }

    // Check if cluster is healthy
    isHealthy() {
        const activeNodes = this.getHealthyNodes().length + 1; // +1 for self
        return activeNodes >= Math.ceil(this.nodes.size / 2);
    }

    // Force cluster state refresh
    async refreshClusterState() {
        if (this.nodes.size > 1) {
            const gossipMessage = {
                type: 'GOSSIP',
                senderId: this.nodeId,
                timestamp: Date.now(),
                nodes: Array.from(this.nodes.values())
            };
            
            await this.broadcastMessage(gossipMessage);
        }
    }

    // Get cluster health metrics
    getHealthMetrics() {
        const now = Date.now();
        const healthyNodes = this.getHealthyNodes().length + 1;
        const totalNodes = this.nodes.size;
        
        return {
            totalNodes,
            healthyNodes,
            healthPercentage: (healthyNodes / totalNodes) * 100,
            isHealthy: this.isHealthy(),
            lastGossip: now,
            averageLatency: this.calculateAverageLatency()
        };
    }

    // Calculate average latency to other nodes
    calculateAverageLatency() {
        // Simplified latency calculation
        const now = Date.now();
        let totalLatency = 0;
        let nodeCount = 0;
        
        for (const [nodeId, lastSeen] of this.lastSeen) {
            if (nodeId !== this.nodeId) {
                totalLatency += (now - lastSeen);
                nodeCount++;
            }
        }
        
        return nodeCount > 0 ? totalLatency / nodeCount : 0;
    }
}

module.exports = ClusterManager;
