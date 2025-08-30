const crypto = require('crypto');

/**
 * Consistent Hash Ring for distributing keys across nodes
 * Uses virtual nodes for better distribution
 */
class HashRing {
    constructor(virtualNodes = 150) {
        this.virtualNodes = virtualNodes;
        this.ring = new Map(); // hash -> node mapping
        this.nodes = new Set();
        this.sortedHashes = [];
    }

    // Add a node to the hash ring
    addNode(nodeId) {
        if (this.nodes.has(nodeId)) {
            return false; // Node already exists
        }

        this.nodes.add(nodeId);

        // Add virtual nodes
        for (let i = 0; i < this.virtualNodes; i++) {
            const virtualNodeKey = `${nodeId}:${i}`;
            const hash = this.hash(virtualNodeKey);
            this.ring.set(hash, nodeId);
        }

        this.rebuildSortedHashes();
        return true;
    }

    // Remove a node from the hash ring
    removeNode(nodeId) {
        if (!this.nodes.has(nodeId)) {
            return false; // Node doesn't exist
        }

        this.nodes.delete(nodeId);

        // Remove virtual nodes
        const hashesToRemove = [];
        for (const [hash, node] of this.ring) {
            if (node === nodeId) {
                hashesToRemove.push(hash);
            }
        }

        for (const hash of hashesToRemove) {
            this.ring.delete(hash);
        }

        this.rebuildSortedHashes();
        return true;
    }

    // Get the node responsible for a given key
    getNode(key) {
        if (this.sortedHashes.length === 0) {
            return null;
        }

        const keyHash = this.hash(key);
        
        // Find the first node with hash >= keyHash
        let left = 0;
        let right = this.sortedHashes.length - 1;
        
        while (left <= right) {
            const mid = Math.floor((left + right) / 2);
            if (this.sortedHashes[mid] >= keyHash) {
                right = mid - 1;
            } else {
                left = mid + 1;
            }
        }

        // If no node found, wrap around to the first node
        const index = left >= this.sortedHashes.length ? 0 : left;
        const nodeHash = this.sortedHashes[index];
        
        return this.ring.get(nodeHash);
    }

    // Get multiple nodes for replication
    getNodes(key, count = 3) {
        if (this.sortedHashes.length === 0) {
            return [];
        }

        const keyHash = this.hash(key);
        const result = [];
        const seenNodes = new Set();
        
        // Find starting position
        let startIndex = 0;
        for (let i = 0; i < this.sortedHashes.length; i++) {
            if (this.sortedHashes[i] >= keyHash) {
                startIndex = i;
                break;
            }
        }

        // Collect unique nodes
        let currentIndex = startIndex;
        while (result.length < count && result.length < this.nodes.size) {
            const nodeHash = this.sortedHashes[currentIndex];
            const nodeId = this.ring.get(nodeHash);
            
            if (!seenNodes.has(nodeId)) {
                result.push(nodeId);
                seenNodes.add(nodeId);
            }
            
            currentIndex = (currentIndex + 1) % this.sortedHashes.length;
            
            // Prevent infinite loop
            if (currentIndex === startIndex && result.length === 0) {
                break;
            }
        }

        return result;
    }

    // Get all nodes in the ring
    getAllNodes() {
        return Array.from(this.nodes);
    }

    // Get the hash range for a specific node
    getNodeRange(nodeId) {
        if (!this.nodes.has(nodeId)) {
            return null;
        }

        const nodeHashes = [];
        for (const [hash, node] of this.ring) {
            if (node === nodeId) {
                nodeHashes.push(hash);
            }
        }

        nodeHashes.sort((a, b) => a - b);
        
        const ranges = [];
        for (const hash of nodeHashes) {
            const index = this.sortedHashes.indexOf(hash);
            const prevIndex = index === 0 ? this.sortedHashes.length - 1 : index - 1;
            const startRange = this.sortedHashes[prevIndex];
            
            ranges.push({
                start: startRange,
                end: hash,
                hash: hash
            });
        }

        return ranges;
    }

    // Get keys that should be migrated when a node is added/removed
    getKeysToMigrate(oldRing, newRing) {
        // This would be used for resharding
        // Implementation depends on having access to all keys
        return [];
    }

    // Hash function using SHA-1
    hash(key) {
        return parseInt(crypto.createHash('sha1').update(key).digest('hex').substring(0, 8), 16);
    }

    // Rebuild the sorted hash array
    rebuildSortedHashes() {
        this.sortedHashes = Array.from(this.ring.keys()).sort((a, b) => a - b);
    }

    // Get ring statistics
    getStats() {
        const distribution = {};
        for (const nodeId of this.nodes) {
            distribution[nodeId] = 0;
        }

        for (const nodeId of this.ring.values()) {
            distribution[nodeId]++;
        }

        return {
            totalVirtualNodes: this.ring.size,
            physicalNodes: this.nodes.size,
            virtualNodesPerNode: this.virtualNodes,
            distribution
        };
    }

    // Calculate hash slots (Redis uses 16384 slots)
    getSlotForKey(key) {
        const hash = this.hash(key);
        return hash % 16384;
    }

    // Get node responsible for a specific slot
    getNodeForSlot(slot) {
        // Map slot back to hash and find node
        const fakeKey = `slot:${slot}`;
        return this.getNode(fakeKey);
    }

    // Serialize the hash ring state
    serialize() {
        return JSON.stringify({
            virtualNodes: this.virtualNodes,
            nodes: Array.from(this.nodes),
            ring: Array.from(this.ring.entries()),
            sortedHashes: this.sortedHashes
        });
    }

    // Deserialize the hash ring state
    static deserialize(data) {
        const parsed = JSON.parse(data);
        const ring = new HashRing(parsed.virtualNodes);
        
        ring.nodes = new Set(parsed.nodes);
        ring.ring = new Map(parsed.ring);
        ring.sortedHashes = parsed.sortedHashes;
        
        return ring;
    }

    // Check if the ring is balanced
    isBalanced(threshold = 0.1) {
        if (this.nodes.size <= 1) return true;

        const stats = this.getStats();
        const expectedPerNode = this.virtualNodes;
        
        for (const [nodeId, count] of Object.entries(stats.distribution)) {
            const ratio = Math.abs(count - expectedPerNode) / expectedPerNode;
            if (ratio > threshold) {
                return false;
            }
        }

        return true;
    }

    // Get load distribution
    getLoadDistribution() {
        const distribution = this.getStats().distribution;
        const total = Object.values(distribution).reduce((sum, count) => sum + count, 0);
        
        const result = {};
        for (const [nodeId, count] of Object.entries(distribution)) {
            result[nodeId] = {
                virtualNodes: count,
                percentage: ((count / total) * 100).toFixed(2)
            };
        }

        return result;
    }
}

module.exports = HashRing;
