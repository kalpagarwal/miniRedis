const EventEmitter = require('events');

/**
 * Replication Manager - Handles master-slave replication
 */
class ReplicationManager extends EventEmitter {
    constructor(storage, cluster, nodeId, config = {}) {
        super();
        
        this.storage = storage;
        this.cluster = cluster;
        this.nodeId = nodeId;
        
        // Replication configuration
        this.replicationFactor = config.replicationFactor || 2;
        this.role = 'master'; // master, slave
        this.masterId = null;
        this.slaves = new Map(); // slaveId -> connection info
        this.masterConnection = null;
        
        // Replication state
        this.replicationOffset = 0;
        this.replicationBacklog = [];
        this.backlogSize = config.backlogSize || 1000;
        this.syncInProgress = false;
        
        // Performance metrics
        this.stats = {
            commandsReplicated: 0,
            replicationLag: 0,
            lastSync: null,
            failedReplications: 0
        };
        
        this.setupReplicationHandlers();
    }

    // Setup event handlers
    setupReplicationHandlers() {
        // Listen for storage changes
        this.storage.on('keyChanged', (event) => {
            if (this.role === 'master') {
                this.replicateEvent(event);
            }
        });
        
        // Listen for cluster topology changes
        if (this.cluster) {
            this.cluster.on('nodeJoined', (nodeInfo) => {
                this.handleNodeJoined(nodeInfo);
            });
            
            this.cluster.on('nodeLeft', (nodeInfo) => {
                this.handleNodeLeft(nodeInfo);
            });
            
            this.cluster.on('nodeFailure', (event) => {
                this.handleNodeFailure(event);
            });
        }
    }

    // Start replication based on cluster topology
    async startReplication() {
        if (!this.cluster) {
            console.log('No cluster manager - replication disabled');
            return;
        }

        await this.evaluateReplicationTopology();
    }

    // Evaluate and setup replication topology
    async evaluateReplicationTopology() {
        const healthyNodes = this.cluster.getHealthyNodes();
        
        if (healthyNodes.length === 0) {
            this.role = 'master';
            console.log(`Node ${this.nodeId} is standalone master`);
            return;
        }

        // For simplified implementation, just set role to master
        this.role = 'master';
        console.log(`Node ${this.nodeId} role: ${this.role}`);
    }

    // Replicate a storage event to slaves
    replicateEvent(event) {
        if (this.role !== 'master' || this.slaves.size === 0) {
            return;
        }

        this.replicationOffset++;
        
        const replicationCommand = {
            type: 'REPLICATE',
            offset: this.replicationOffset,
            event: event,
            timestamp: Date.now()
        };

        // Add to backlog
        this.replicationBacklog.push(replicationCommand);
        if (this.replicationBacklog.length > this.backlogSize) {
            this.replicationBacklog.shift();
        }

        this.stats.commandsReplicated++;
    }

    // Replicate a command to slaves
    replicateCommand(command) {
        const event = {
            operation: 'COMMAND',
            command: command,
            nodeId: this.nodeId
        };
        
        this.replicateEvent(event);
    }

    // Handle node joined cluster
    async handleNodeJoined(nodeInfo) {
        console.log(`Replication: Node joined ${nodeInfo.id}`);
    }

    // Handle node left cluster
    handleNodeLeft(nodeInfo) {
        console.log(`Replication: Node left ${nodeInfo.id}`);
    }

    // Handle node failure
    handleNodeFailure(event) {
        const { nodeId } = event;
        console.log(`Replication: Node failed ${nodeId}`);
    }

    // Get replication status
    getReplicationInfo() {
        return {
            role: this.role,
            masterId: this.masterId,
            slaves: Array.from(this.slaves.keys()),
            replicationOffset: this.replicationOffset,
            backlogSize: this.replicationBacklog.length,
            stats: this.stats,
            syncInProgress: this.syncInProgress
        };
    }

    // Get replication lag for all slaves
    getReplicationLag() {
        const lag = {};
        
        for (const [slaveId, slave] of this.slaves) {
            lag[slaveId] = {
                offsetLag: this.replicationOffset - (slave.offset || 0),
                timeLag: Date.now() - (slave.lastSync || Date.now())
            };
        }
        
        return lag;
    }

    // Check replication health
    isReplicationHealthy() {
        if (this.role === 'slave') {
            return this.masterConnection && !this.masterConnection.destroyed;
        }
        
        // For master, simplified health check
        return true;
    }

    // Stop replication
    async stop() {
        // Close all slave connections
        for (const [slaveId, slave] of this.slaves) {
            try {
                if (slave.connection) {
                    slave.connection.destroy();
                }
            } catch (error) {
                // Ignore errors
            }
        }
        this.slaves.clear();
        
        // Close master connection
        if (this.masterConnection) {
            this.masterConnection.destroy();
            this.masterConnection = null;
        }
        
        console.log('Replication stopped');
    }
}

module.exports = ReplicationManager;
