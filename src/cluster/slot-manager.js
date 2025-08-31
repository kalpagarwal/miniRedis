/**
 * Redis-style Slot Manager
 * Implements Redis Cluster slot-based sharding with 16384 slots (0-16383)
 * Uses CRC16 algorithm for consistent slot assignment
 */

const EventEmitter = require('events');

// CRC16 implementation as used by Redis
class CRC16 {
    static XMODEMTAB = [
        0x0000, 0x1021, 0x2042, 0x3063, 0x4084, 0x50a5, 0x60c6, 0x70e7,
        0x8108, 0x9129, 0xa14a, 0xb16b, 0xc18c, 0xd1ad, 0xe1ce, 0xf1ef,
        0x1231, 0x0210, 0x3273, 0x2252, 0x52b5, 0x4294, 0x72f7, 0x62d6,
        0x9339, 0x8318, 0xb37b, 0xa35a, 0xd3bd, 0xc39c, 0xf3ff, 0xe3de,
        0x2462, 0x3443, 0x0420, 0x1401, 0x64e6, 0x74c7, 0x44a4, 0x5485,
        0xa56a, 0xb54b, 0x8528, 0x9509, 0xe5ee, 0xf5cf, 0xc5ac, 0xd58d,
        0x3653, 0x2672, 0x1611, 0x0630, 0x76d7, 0x66f6, 0x5695, 0x46b4,
        0xb75b, 0xa77a, 0x9719, 0x8738, 0xf7df, 0xe7fe, 0xd79d, 0xc7bc,
        0x48c4, 0x58e5, 0x6886, 0x78a7, 0x0840, 0x1861, 0x2802, 0x3823,
        0xc9cc, 0xd9ed, 0xe98e, 0xf9af, 0x8948, 0x9969, 0xa90a, 0xb92b,
        0x5af5, 0x4ad4, 0x7ab7, 0x6a96, 0x1a71, 0x0a50, 0x3a33, 0x2a12,
        0xdbfd, 0xcbdc, 0xfbbf, 0xeb9e, 0x9b79, 0x8b58, 0xbb3b, 0xab1a,
        0x6ca6, 0x7c87, 0x4ce4, 0x5cc5, 0x2c22, 0x3c03, 0x0c60, 0x1c41,
        0xedae, 0xfd8f, 0xcdec, 0xddcd, 0xad2a, 0xbd0b, 0x8d68, 0x9d49,
        0x7e97, 0x6eb6, 0x5ed5, 0x4ef4, 0x3e13, 0x2e32, 0x1e51, 0x0e70,
        0xff9f, 0xefbe, 0xdfdd, 0xcffc, 0xbf1b, 0xaf3a, 0x9f59, 0x8f78,
        0x9188, 0x81a9, 0xb1ca, 0xa1eb, 0xd10c, 0xc12d, 0xf14e, 0xe16f,
        0x1080, 0x00a1, 0x30c2, 0x20e3, 0x5004, 0x4025, 0x7046, 0x6067,
        0x83b9, 0x9398, 0xa3fb, 0xb3da, 0xc33d, 0xd31c, 0xe37f, 0xf35e,
        0x02b1, 0x1290, 0x22f3, 0x32d2, 0x4235, 0x5214, 0x6277, 0x7256,
        0xb5ea, 0xa5cb, 0x95a8, 0x8589, 0xf56e, 0xe54f, 0xd52c, 0xc50d,
        0x34e2, 0x24c3, 0x14a0, 0x0481, 0x7466, 0x6447, 0x5424, 0x4405,
        0xa7db, 0xb7fa, 0x8799, 0x97b8, 0xe75f, 0xf77e, 0xc71d, 0xd73c,
        0x26d3, 0x36f2, 0x0691, 0x16b0, 0x6657, 0x7676, 0x4615, 0x5634,
        0xd94c, 0xc96d, 0xf90e, 0xe92f, 0x99c8, 0x89e9, 0xb98a, 0xa9ab,
        0x5844, 0x4865, 0x7806, 0x6827, 0x18c0, 0x08e1, 0x3882, 0x28a3,
        0xcb7d, 0xdb5c, 0xeb3f, 0xfb1e, 0x8bf9, 0x9bd8, 0xabbb, 0xbb9a,
        0x4a75, 0x5a54, 0x6a37, 0x7a16, 0x0af1, 0x1ad0, 0x2ab3, 0x3a92,
        0xfd2e, 0xed0f, 0xdd6c, 0xcd4d, 0xbdaa, 0xad8b, 0x9de8, 0x8dc9,
        0x7c26, 0x6c07, 0x5c64, 0x4c45, 0x3ca2, 0x2c83, 0x1ce0, 0x0cc1,
        0xef1f, 0xff3e, 0xcf5d, 0xdf7c, 0xaf9b, 0xbfba, 0x8fd9, 0x9ff8,
        0x6e17, 0x7e36, 0x4e55, 0x5e74, 0x2e93, 0x3eb2, 0x0ed1, 0x1ef0
    ];

    static compute(buffer) {
        let crc = 0;
        for (let i = 0; i < buffer.length; i++) {
            crc = ((crc << 8) ^ this.XMODEMTAB[((crc >> 8) ^ buffer[i]) & 0x00FF]) & 0xFFFF;
        }
        return crc;
    }
}

class SlotManager extends EventEmitter {
    constructor() {
        super();
        
        // Total number of slots (Redis uses 16384)
        this.TOTAL_SLOTS = 16384;
        
        // Slot assignments: slot -> nodeId
        this.slots = new Array(this.TOTAL_SLOTS).fill(null);
        
        // Node to slots mapping: nodeId -> Set of slots
        this.nodeSlots = new Map();
        
        // Migration state: slot -> {from, to, state}
        this.migrations = new Map();
        
        // Nodes in the cluster
        this.nodes = new Map();
        
        // Epoch for configuration versioning
        this.configEpoch = 0;
    }

    /**
     * Calculate slot for a given key using CRC16
     * Handles hash tags like {user}:1234 where only 'user' is hashed
     */
    keyToSlot(key) {
        // Handle hash tags for key grouping
        const start = key.indexOf('{');
        if (start !== -1) {
            const end = key.indexOf('}', start + 1);
            if (end !== -1 && end !== start + 1) {
                key = key.substring(start + 1, end);
            }
        }
        
        // Convert key to buffer and compute CRC16
        const buffer = Buffer.from(key);
        const crc = CRC16.compute(buffer);
        
        // Return slot number (0-16383)
        return crc & (this.TOTAL_SLOTS - 1);
    }

    /**
     * Add a node to the cluster
     */
    addNode(nodeId, nodeInfo = {}) {
        if (this.nodes.has(nodeId)) {
            return false;
        }
        
        this.nodes.set(nodeId, {
            id: nodeId,
            slots: new Set(),
            state: 'active',
            ...nodeInfo
        });
        
        this.nodeSlots.set(nodeId, new Set());
        
        this.emit('nodeAdded', { nodeId, nodeInfo });
        return true;
    }

    /**
     * Remove a node from the cluster
     */
    removeNode(nodeId) {
        if (!this.nodes.has(nodeId)) {
            return false;
        }
        
        // Clear slot assignments for this node
        const nodeSlots = this.nodeSlots.get(nodeId);
        if (nodeSlots) {
            for (const slot of nodeSlots) {
                this.slots[slot] = null;
            }
        }
        
        this.nodes.delete(nodeId);
        this.nodeSlots.delete(nodeId);
        
        this.emit('nodeRemoved', { nodeId });
        return true;
    }

    /**
     * Assign a range of slots to a node
     */
    assignSlots(nodeId, startSlot, endSlot) {
        if (!this.nodes.has(nodeId)) {
            throw new Error(`Node ${nodeId} not found`);
        }
        
        if (startSlot < 0 || endSlot >= this.TOTAL_SLOTS || startSlot > endSlot) {
            throw new Error(`Invalid slot range: ${startSlot}-${endSlot}`);
        }
        
        const conflicts = [];
        
        // Check for conflicts
        for (let slot = startSlot; slot <= endSlot; slot++) {
            if (this.slots[slot] !== null && this.slots[slot] !== nodeId) {
                conflicts.push({
                    slot,
                    currentOwner: this.slots[slot]
                });
            }
        }
        
        if (conflicts.length > 0 && !this.allowConflicts) {
            throw new Error(`Slot conflicts detected: ${JSON.stringify(conflicts)}`);
        }
        
        // Assign slots
        for (let slot = startSlot; slot <= endSlot; slot++) {
            const previousOwner = this.slots[slot];
            
            // Remove from previous owner
            if (previousOwner && previousOwner !== nodeId) {
                const prevNodeSlots = this.nodeSlots.get(previousOwner);
                if (prevNodeSlots) {
                    prevNodeSlots.delete(slot);
                }
            }
            
            // Assign to new owner
            this.slots[slot] = nodeId;
            this.nodeSlots.get(nodeId).add(slot);
        }
        
        this.configEpoch++;
        
        this.emit('slotsAssigned', {
            nodeId,
            startSlot,
            endSlot,
            configEpoch: this.configEpoch
        });
        
        return true;
    }

    /**
     * Get the node responsible for a specific slot
     */
    getNodeForSlot(slot) {
        if (slot < 0 || slot >= this.TOTAL_SLOTS) {
            throw new Error(`Invalid slot: ${slot}`);
        }
        return this.slots[slot];
    }

    /**
     * Get the node responsible for a key
     */
    getNodeForKey(key) {
        const slot = this.keyToSlot(key);
        return this.getNodeForSlot(slot);
    }

    /**
     * Get all slots assigned to a node
     */
    getSlotsForNode(nodeId) {
        return this.nodeSlots.get(nodeId) || new Set();
    }

    /**
     * Check if a node owns a specific slot
     */
    nodeOwnsSlot(nodeId, slot) {
        return this.slots[slot] === nodeId;
    }

    /**
     * Automatically distribute slots among nodes
     */
    autoDistributeSlots() {
        const nodeIds = Array.from(this.nodes.keys());
        if (nodeIds.length === 0) {
            return;
        }
        
        const slotsPerNode = Math.floor(this.TOTAL_SLOTS / nodeIds.length);
        const remainder = this.TOTAL_SLOTS % nodeIds.length;
        
        let currentSlot = 0;
        
        for (let i = 0; i < nodeIds.length; i++) {
            const nodeId = nodeIds[i];
            const slotsToAssign = slotsPerNode + (i < remainder ? 1 : 0);
            const endSlot = currentSlot + slotsToAssign - 1;
            
            this.assignSlots(nodeId, currentSlot, endSlot);
            currentSlot = endSlot + 1;
        }
        
        console.log(`Auto-distributed ${this.TOTAL_SLOTS} slots among ${nodeIds.length} nodes`);
    }

    /**
     * Start migrating a slot from one node to another
     */
    startMigration(slot, fromNodeId, toNodeId) {
        if (this.slots[slot] !== fromNodeId) {
            throw new Error(`Node ${fromNodeId} doesn't own slot ${slot}`);
        }
        
        if (!this.nodes.has(toNodeId)) {
            throw new Error(`Target node ${toNodeId} not found`);
        }
        
        this.migrations.set(slot, {
            slot,
            from: fromNodeId,
            to: toNodeId,
            state: 'migrating',
            startTime: Date.now()
        });
        
        this.emit('migrationStarted', {
            slot,
            fromNodeId,
            toNodeId
        });
        
        return true;
    }

    /**
     * Complete a slot migration
     */
    completeMigration(slot) {
        const migration = this.migrations.get(slot);
        if (!migration) {
            throw new Error(`No migration found for slot ${slot}`);
        }
        
        // Transfer ownership (allow conflicts during migration)
        const previousAllowConflicts = this.allowConflicts;
        this.allowConflicts = true;
        this.assignSlots(migration.to, slot, slot);
        this.allowConflicts = previousAllowConflicts;
        
        // Clean up migration state
        this.migrations.delete(slot);
        
        this.emit('migrationCompleted', {
            slot,
            fromNodeId: migration.from,
            toNodeId: migration.to,
            duration: Date.now() - migration.startTime
        });
        
        return true;
    }

    /**
     * Get slot migration state
     */
    getMigrationState(slot) {
        return this.migrations.get(slot);
    }

    /**
     * Check if any slots are currently migrating
     */
    hasMigrations() {
        return this.migrations.size > 0;
    }

    /**
     * Get cluster slots in Redis format
     * Returns array of [startSlot, endSlot, [masterHost, masterPort, masterId]]
     */
    getClusterSlots() {
        const result = [];
        let currentNode = null;
        let startSlot = null;
        
        for (let slot = 0; slot < this.TOTAL_SLOTS; slot++) {
            const nodeId = this.slots[slot];
            
            if (nodeId !== currentNode) {
                // Finish previous range
                if (currentNode !== null && startSlot !== null) {
                    const nodeInfo = this.nodes.get(currentNode);
                    result.push([
                        startSlot,
                        slot - 1,
                        [nodeInfo.host || 'localhost', nodeInfo.port || 6379, currentNode]
                    ]);
                }
                
                // Start new range
                currentNode = nodeId;
                startSlot = nodeId !== null ? slot : null;
            }
        }
        
        // Finish last range
        if (currentNode !== null && startSlot !== null) {
            const nodeInfo = this.nodes.get(currentNode);
            result.push([
                startSlot,
                this.TOTAL_SLOTS - 1,
                [nodeInfo.host || 'localhost', nodeInfo.port || 6379, currentNode]
            ]);
        }
        
        return result;
    }

    /**
     * Get statistics about slot distribution
     */
    getStats() {
        const stats = {
            totalSlots: this.TOTAL_SLOTS,
            assignedSlots: 0,
            unassignedSlots: 0,
            migratingSlots: this.migrations.size,
            nodeDistribution: {},
            configEpoch: this.configEpoch
        };
        
        // Initialize node distribution
        for (const nodeId of this.nodes.keys()) {
            stats.nodeDistribution[nodeId] = {
                slots: 0,
                percentage: 0
            };
        }
        
        // Count slot distribution
        for (let slot = 0; slot < this.TOTAL_SLOTS; slot++) {
            const nodeId = this.slots[slot];
            if (nodeId !== null) {
                stats.assignedSlots++;
                if (stats.nodeDistribution[nodeId]) {
                    stats.nodeDistribution[nodeId].slots++;
                }
            } else {
                stats.unassignedSlots++;
            }
        }
        
        // Calculate percentages
        for (const nodeId in stats.nodeDistribution) {
            const slots = stats.nodeDistribution[nodeId].slots;
            stats.nodeDistribution[nodeId].percentage = 
                ((slots / this.TOTAL_SLOTS) * 100).toFixed(2);
        }
        
        return stats;
    }

    /**
     * Check if cluster is fully covered (all slots assigned)
     */
    isFullyCovered() {
        for (let slot = 0; slot < this.TOTAL_SLOTS; slot++) {
            if (this.slots[slot] === null) {
                return false;
            }
        }
        return true;
    }

    /**
     * Get unassigned slots
     */
    getUnassignedSlots() {
        const unassigned = [];
        for (let slot = 0; slot < this.TOTAL_SLOTS; slot++) {
            if (this.slots[slot] === null) {
                unassigned.push(slot);
            }
        }
        return unassigned;
    }

    /**
     * Rebalance slots across nodes
     */
    rebalanceSlots() {
        const nodeIds = Array.from(this.nodes.keys());
        if (nodeIds.length === 0) {
            return;
        }
        
        const targetSlotsPerNode = Math.floor(this.TOTAL_SLOTS / nodeIds.length);
        const migrations = [];
        
        // Calculate required migrations
        for (const nodeId of nodeIds) {
            const currentSlots = this.nodeSlots.get(nodeId).size;
            const delta = targetSlotsPerNode - currentSlots;
            
            if (delta !== 0) {
                migrations.push({
                    nodeId,
                    currentSlots,
                    targetSlots: targetSlotsPerNode,
                    delta
                });
            }
        }
        
        // Sort nodes by delta (nodes with excess slots first)
        migrations.sort((a, b) => b.delta - a.delta);
        
        console.log('Rebalancing slots:', migrations);
        
        // Perform rebalancing
        // This is a simplified version - a real implementation would
        // migrate slots gradually to minimize disruption
        this.autoDistributeSlots();
        
        this.emit('rebalanced', { migrations });
    }

    /**
     * Export cluster configuration
     */
    exportConfig() {
        return {
            configEpoch: this.configEpoch,
            nodes: Array.from(this.nodes.entries()).map(([id, info]) => ({
                id,
                ...info,
                slots: Array.from(this.nodeSlots.get(id))
            })),
            slots: this.slots,
            migrations: Array.from(this.migrations.entries())
        };
    }

    /**
     * Import cluster configuration
     */
    importConfig(config) {
        this.configEpoch = config.configEpoch || 0;
        
        // Clear current state
        this.nodes.clear();
        this.nodeSlots.clear();
        this.migrations.clear();
        this.slots.fill(null);
        
        // Import nodes
        for (const nodeConfig of config.nodes) {
            this.addNode(nodeConfig.id, nodeConfig);
            if (nodeConfig.slots) {
                for (const slot of nodeConfig.slots) {
                    this.slots[slot] = nodeConfig.id;
                    this.nodeSlots.get(nodeConfig.id).add(slot);
                }
            }
        }
        
        // Import migrations
        if (config.migrations) {
            for (const [slot, migration] of config.migrations) {
                this.migrations.set(slot, migration);
            }
        }
        
        console.log('Configuration imported successfully');
    }

    /**
     * Clear all slot assignments
     */
    clearSlots() {
        this.slots.fill(null);
        for (const nodeSlots of this.nodeSlots.values()) {
            nodeSlots.clear();
        }
        this.migrations.clear();
        this.configEpoch++;
    }
}

module.exports = SlotManager;
