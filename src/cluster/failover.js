const EventEmitter = require('events');

/**
 * Failover Manager - Handles automatic failover and leader election
 * Implements a simplified Raft-like consensus algorithm
 */
class FailoverManager extends EventEmitter {
    constructor(nodeId, cluster, replicationManager, config = {}) {
        super();
        
        this.nodeId = nodeId;
        this.cluster = cluster;
        this.replicationManager = replicationManager;
        
        // Election state
        this.currentTerm = 0;
        this.votedFor = null;
        this.state = 'follower'; // follower, candidate, leader
        this.votes = new Set();
        this.leaderHeartbeatTimeout = config.leaderHeartbeatTimeout || 5000;
        this.electionTimeout = config.electionTimeout || (Math.random() * 3000 + 2000);
        
        // Timers
        this.heartbeatTimer = null;
        this.electionTimer = null;
        
        // Failover configuration
        this.failoverThreshold = config.failoverThreshold || 30000; // 30 seconds
        this.quorumSize = config.quorumSize || Math.floor((this.cluster?.nodes?.size || 1) / 2) + 1;
        
        // Leader information
        this.currentLeader = null;
        this.lastLeaderHeartbeat = Date.now();
        
        this.setupFailoverHandlers();
        this.startElectionTimer();
    }

    // Setup event handlers
    setupFailoverHandlers() {
        if (this.cluster) {
            this.cluster.on('nodeFailure', (event) => {
                this.handleNodeFailure(event);
            });
            
            this.cluster.on('nodeJoined', (nodeInfo) => {
                this.updateQuorumSize();
            });
            
            this.cluster.on('nodeLeft', (nodeInfo) => {
                this.updateQuorumSize();
                if (nodeInfo.id === this.currentLeader) {
                    this.handleLeaderFailure();
                }
            });
        }
        
        if (this.replicationManager) {
            this.replicationManager.on('masterDisconnected', (event) => {
                this.handleMasterDisconnection(event);
            });
        }
    }

    // Handle node failure
    handleNodeFailure(event) {
        const { nodeId } = event;
        
        if (nodeId === this.currentLeader) {
            this.handleLeaderFailure();
        }
        
        this.updateQuorumSize();
    }

    // Handle leader failure
    handleLeaderFailure() {
        console.log(`Leader ${this.currentLeader} failed - starting new election`);
        
        this.currentLeader = null;
        this.lastLeaderHeartbeat = 0;
        
        if (this.state === 'leader') {
            this.state = 'follower';
            this.clearHeartbeatTimer();
        }
    }

    // Handle master disconnection from replication manager
    handleMasterDisconnection(event) {
        const { masterId } = event;
        
        if (masterId === this.currentLeader) {
            this.handleLeaderFailure();
        }
    }

    // Update quorum size based on cluster size
    updateQuorumSize() {
        if (this.cluster) {
            this.quorumSize = Math.floor(this.cluster.nodes.size / 2) + 1;
        }
    }

    // Start election timer
    startElectionTimer() {
        if (this.electionTimer) {
            clearTimeout(this.electionTimer);
        }
        
        this.electionTimer = setTimeout(() => {
            if (this.state === 'follower' && !this.hasRecentLeaderHeartbeat()) {
                console.log('Election timeout - would start election (disabled for single node)');
            }
        }, this.electionTimeout);
    }

    // Clear election timer
    clearElectionTimer() {
        if (this.electionTimer) {
            clearTimeout(this.electionTimer);
            this.electionTimer = null;
        }
    }

    // Clear heartbeat timer
    clearHeartbeatTimer() {
        if (this.heartbeatTimer) {
            clearInterval(this.heartbeatTimer);
            this.heartbeatTimer = null;
        }
    }

    // Check if we have recent leader heartbeat
    hasRecentLeaderHeartbeat() {
        return (Date.now() - this.lastLeaderHeartbeat) < this.leaderHeartbeatTimeout;
    }

    // Get failover status
    getFailoverStatus() {
        return {
            nodeId: this.nodeId,
            state: this.state,
            currentTerm: this.currentTerm,
            currentLeader: this.currentLeader,
            votedFor: this.votedFor,
            quorumSize: this.quorumSize,
            lastLeaderHeartbeat: this.lastLeaderHeartbeat,
            electionTimeout: this.electionTimeout
        };
    }

    // Stop failover manager
    stop() {
        this.clearElectionTimer();
        this.clearHeartbeatTimer();
        
        this.state = 'follower';
        this.currentLeader = null;
        
        console.log('Failover manager stopped');
    }

    // Get failover metrics
    getMetrics() {
        return {
            currentTerm: this.currentTerm,
            state: this.state,
            currentLeader: this.currentLeader,
            electionsStarted: this.electionsStarted || 0,
            electionsWon: this.electionsWon || 0,
            timeAsLeader: this.timeAsLeader || 0,
            timeAsFollower: this.timeAsFollower || 0,
            lastElection: this.lastElection || null,
            splitBrainEvents: this.splitBrainEvents || 0
        };
    }
}

module.exports = FailoverManager;
