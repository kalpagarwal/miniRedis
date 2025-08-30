const fs = require('fs').promises;
const path = require('path');

/**
 * Persistence Manager - Handles AOF (Append Only File) and RDB snapshots
 */
class PersistenceManager {
    constructor(storage, config = {}) {
        this.storage = storage;
        
        // Configuration
        this.dataDir = config.dataDir || './data';
        this.aofEnabled = config.aof !== false;
        this.snapshotEnabled = config.snapshot !== false;
        this.aofFilename = config.aofFilename || 'appendonly.aof';
        this.snapshotFilename = config.snapshotFilename || 'dump.rdb';
        
        // AOF settings
        this.aofSyncPolicy = config.aofSyncPolicy || 'everysec'; // always, everysec, no
        this.aofBuffer = [];
        this.aofFlushInterval = null;
        
        // Snapshot settings
        this.snapshotChangesThreshold = config.snapshotChangesThreshold || 1000;
        this.changesSinceSnapshot = 0;
        
        // State
        this.lastSave = Date.now();
        this.lastAofFlush = Date.now();
        this.isSnapshotInProgress = false;
        this.isAofRewriteInProgress = false;
        
        this.setupPersistence();
    }

    // Setup persistence handlers
    async setupPersistence() {
        // Create data directory
        try {
            await fs.mkdir(this.dataDir, { recursive: true });
        } catch (error) {
            console.error('Failed to create data directory:', error);
        }

        // Setup AOF
        if (this.aofEnabled) {
            await this.setupAOF();
        }

        // Listen for storage changes
        this.storage.on('keyChanged', (event) => {
            this.handleStorageChange(event);
        });

        console.log('Persistence manager initialized');
    }

    // Setup AOF (Append Only File)
    async setupAOF() {
        if (this.aofSyncPolicy === 'everysec') {
            this.aofFlushInterval = setInterval(() => {
                this.flushAOF();
            }, 1000);
        }
        
        console.log('AOF enabled with sync policy:', this.aofSyncPolicy);
    }

    // Handle storage changes for persistence
    handleStorageChange(event) {
        this.changesSinceSnapshot++;
        
        if (this.aofEnabled) {
            this.appendToAOF(event);
        }
    }

    // Append operation to AOF
    appendToAOF(event) {
        const aofEntry = {
            timestamp: Date.now(),
            operation: event.operation,
            key: event.key,
            value: event.value,
            field: event.field,
            values: event.values,
            members: event.members,
            score: event.score,
            member: event.member
        };
        
        this.aofBuffer.push(JSON.stringify(aofEntry));
        
        if (this.aofSyncPolicy === 'always') {
            this.flushAOF();
        }
    }

    // Flush AOF buffer to disk
    async flushAOF() {
        if (this.aofBuffer.length === 0) return;
        
        try {
            const aofPath = path.join(this.dataDir, this.aofFilename);
            const data = this.aofBuffer.join('\n') + '\n';
            
            await fs.appendFile(aofPath, data);
            this.aofBuffer = [];
            this.lastAofFlush = Date.now();
            
        } catch (error) {
            console.error('Failed to flush AOF:', error);
        }
    }

    // Create RDB snapshot
    async createSnapshot() {
        if (this.isSnapshotInProgress) {
            console.log('Snapshot already in progress');
            return;
        }

        this.isSnapshotInProgress = true;
        
        try {
            console.log('Creating snapshot...');
            
            const snapshotData = {
                version: '1.0',
                timestamp: Date.now(),
                nodeId: this.storage.nodeId || 'unknown',
                data: this.storage.serialize(),
                metadata: {
                    keys: this.storage.dbsize(),
                    expires: this.storage.expiration.size,
                    changesSinceSnapshot: this.changesSinceSnapshot
                }
            };
            
            const snapshotPath = path.join(this.dataDir, this.snapshotFilename);
            const tempPath = snapshotPath + '.tmp';
            
            // Write to temporary file first
            await fs.writeFile(tempPath, JSON.stringify(snapshotData, null, 2));
            
            // Atomic rename
            await fs.rename(tempPath, snapshotPath);
            
            this.lastSave = Date.now();
            this.changesSinceSnapshot = 0;
            
            console.log(`Snapshot created: ${snapshotPath}`);
            
        } catch (error) {
            console.error('Snapshot creation failed:', error);
            throw error;
        } finally {
            this.isSnapshotInProgress = false;
        }
    }

    // Get persistence statistics
    getStats() {
        return {
            aof: {
                enabled: this.aofEnabled,
                syncPolicy: this.aofSyncPolicy,
                bufferSize: this.aofBuffer.length,
                lastFlush: this.lastAofFlush,
                rewriteInProgress: this.isAofRewriteInProgress
            },
            snapshot: {
                enabled: this.snapshotEnabled,
                lastSave: this.lastSave,
                changesSinceSnapshot: this.changesSinceSnapshot,
                snapshotInProgress: this.isSnapshotInProgress,
                threshold: this.snapshotChangesThreshold
            },
            dataDir: this.dataDir
        };
    }

    // Get persistence health
    getHealth() {
        const now = Date.now();
        
        return {
            aofHealth: {
                enabled: this.aofEnabled,
                lastFlush: this.lastAofFlush,
                timeSinceFlush: now - this.lastAofFlush,
                bufferSize: this.aofBuffer.length,
                healthy: this.aofEnabled ? (now - this.lastAofFlush) < 60000 : true
            },
            snapshotHealth: {
                enabled: this.snapshotEnabled,
                lastSave: this.lastSave,
                timeSinceSave: now - this.lastSave,
                changesSinceSnapshot: this.changesSinceSnapshot,
                healthy: this.snapshotEnabled ? (now - this.lastSave) < 24 * 60 * 60 * 1000 : true
            }
        };
    }

    // Stop persistence
    async stop() {
        // Flush any pending AOF data
        if (this.aofEnabled && this.aofBuffer.length > 0) {
            await this.flushAOF();
        }
        
        // Clear intervals
        if (this.aofFlushInterval) {
            clearInterval(this.aofFlushInterval);
        }
        
        console.log('Persistence stopped');
    }
}

module.exports = PersistenceManager;
