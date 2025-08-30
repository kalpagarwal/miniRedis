const net = require('net');
const { v4: uuidv4 } = require('uuid');

// Core components
const RedisStorage = require('./core/storage');
const RESPParser = require('./protocol/resp');
const CommandProcessor = require('./protocol/commands');

// Clustering components
const ClusterManager = require('./cluster/cluster-manager');
const FailoverManager = require('./cluster/failover');

// Replication and persistence
const ReplicationManager = require('./replication/replication-manager');
const PersistenceManager = require('./persistence/persistence');

/**
 * MiniRedis Server - Main server implementation
 */
class MiniRedisServer {
    constructor(config = {}) {
        this.config = {
            port: config.port || 6379,
            host: config.host || 'localhost',
            nodeId: config.nodeId || uuidv4(),
            
            // Cluster configuration
            cluster: config.cluster !== false,
            seedNodes: config.seedNodes || [],
            
            // Replication configuration
            replicationFactor: config.replicationFactor || 2,
            
            // Persistence configuration
            persistence: config.persistence !== false,
            dataDir: config.dataDir || './data',
            
            // Other settings
            maxClients: config.maxClients || 10000,
            timeout: config.timeout || 0,
            
            ...config
        };

        // Core components
        this.storage = new RedisStorage();
        this.server = null;
        this.clients = new Map();
        this.isRunning = false;

        // Advanced components
        this.cluster = null;
        this.replicationManager = null;
        this.failoverManager = null;
        this.persistenceManager = null;
        this.commandProcessor = null;

        // Metrics
        this.stats = {
            totalConnections: 0,
            totalCommands: 0,
            startTime: Date.now(),
            uptime: 0
        };

        this.initializeComponents();
    }

    // Initialize all components
    initializeComponents() {
        // Initialize cluster manager
        if (this.config.cluster) {
            this.cluster = new ClusterManager(
                this.config.nodeId,
                this.config.port,
                {
                    host: this.config.host,
                    seedNodes: this.config.seedNodes,
                    clusterPort: this.config.port + 10000
                }
            );
        }

        // Initialize replication manager
        this.replicationManager = new ReplicationManager(
            this.storage,
            this.cluster,
            this.config.nodeId,
            {
                replicationFactor: this.config.replicationFactor
            }
        );

        // Initialize failover manager
        if (this.cluster) {
            this.failoverManager = new FailoverManager(
                this.config.nodeId,
                this.cluster,
                this.replicationManager
            );
        }

        // Initialize persistence manager
        if (this.config.persistence) {
            this.persistenceManager = new PersistenceManager(
                this.storage,
                {
                    dataDir: this.config.dataDir,
                    aof: this.config.aof,
                    snapshot: this.config.snapshot
                }
            );
        }

        // Initialize command processor
        this.commandProcessor = new CommandProcessor(
            this.storage,
            this.cluster,
            this.replicationManager
        );

        this.setupEventHandlers();
    }

    // Setup event handlers
    setupEventHandlers() {
        // Handle failover events
        if (this.failoverManager) {
            this.failoverManager.on('becameLeader', (event) => {
                console.log(`Node became cluster leader: term ${event.term}`);
            });

            this.failoverManager.on('leaderChanged', (event) => {
                console.log(`New cluster leader: ${event.leaderId}`);
            });
        }

        // Handle replication events
        this.replicationManager.on('slaveAdded', (event) => {
            console.log(`Slave added: ${event.slaveNodeId}`);
        });

        this.replicationManager.on('promotedToMaster', (event) => {
            console.log(`Promoted to master after failover from ${event.oldMasterId}`);
        });

        // Handle cluster events
        if (this.cluster) {
            this.cluster.on('nodeJoined', (nodeInfo) => {
                console.log(`Node joined cluster: ${nodeInfo.id}`);
            });

            this.cluster.on('nodeLeft', (nodeInfo) => {
                console.log(`Node left cluster: ${nodeInfo.id}`);
            });
        }
    }

    // Start the server
    async start() {
        try {
            // Start cluster first
            if (this.cluster) {
                await this.cluster.start();
            }

            // Start replication
            await this.replicationManager.startReplication();

            // Create main server
            this.server = net.createServer((socket) => {
                this.handleClientConnection(socket);
            });

            // Start listening
            await new Promise((resolve, reject) => {
                this.server.listen(this.config.port, this.config.host, (error) => {
                    if (error) {
                        reject(error);
                    } else {
                        resolve();
                    }
                });
            });

            this.isRunning = true;
            console.log(`MiniRedis server started on ${this.config.host}:${this.config.port}`);
            console.log(`Node ID: ${this.config.nodeId}`);
            console.log(`Cluster mode: ${this.config.cluster ? 'enabled' : 'disabled'}`);
            console.log(`Persistence: ${this.config.persistence ? 'enabled' : 'disabled'}`);

            // Start metrics collection
            this.startMetricsCollection();

        } catch (error) {
            console.error('Failed to start server:', error);
            throw error;
        }
    }

    // Handle new client connections
    handleClientConnection(socket) {
        const clientId = uuidv4();
        const parser = new RESPParser();
        
        const client = {
            id: clientId,
            socket: socket,
            parser: parser,
            subscribedChannels: new Set(),
            isSubscribed: false,
            connectedAt: Date.now(),
            commandCount: 0
        };

        this.clients.set(clientId, client);
        this.stats.totalConnections++;

        console.log(`Client connected: ${clientId} from ${socket.remoteAddress}`);

        socket.setEncoding('utf8');
        
        // Add sendMessage method for PubSub
        client.sendMessage = (channel, message) => {
            const response = RESPParser.encode(['message', channel, message]);
            socket.write(response);
        };

        socket.on('data', async (data) => {
            try {
                const commands = parser.parse(data);
                
                for (const command of commands) {
                    if (command) {
                        await this.processCommand(client, command);
                    }
                }
            } catch (error) {
                console.error('Command processing error:', error);
                const errorResponse = RESPParser.encodeError(error.message);
                socket.write(errorResponse);
            }
        });

        socket.on('error', (error) => {
            console.error(`Client ${clientId} error:`, error);
            this.disconnectClient(clientId);
        });

        socket.on('close', () => {
            console.log(`Client disconnected: ${clientId}`);
            this.disconnectClient(clientId);
        });

        // Set timeout if configured
        if (this.config.timeout > 0) {
            socket.setTimeout(this.config.timeout * 1000, () => {
                socket.destroy();
            });
        }
    }

    // Process a command from client
    async processCommand(client, command) {
        try {
            client.commandCount++;
            this.stats.totalCommands++;

            const result = await this.commandProcessor.execute(command, client);
            
            // Handle special responses (like cluster redirects)
            if (result && result.error === 'MOVED') {
                const response = `-MOVED ${result.slot} ${result.host}:${result.port}\r\n`;
                client.socket.write(response);
                return;
            }

            // Handle QUIT command
            if (command[0].toString().toUpperCase() === 'QUIT') {
                client.socket.end(RESPParser.encode('OK'));
                return;
            }

            // Send response
            const response = RESPParser.encode(result);
            client.socket.write(response);

        } catch (error) {
            const errorResponse = RESPParser.encodeError(error.message);
            client.socket.write(errorResponse);
        }
    }

    // Disconnect a client
    disconnectClient(clientId) {
        const client = this.clients.get(clientId);
        if (client) {
            // Unsubscribe from all channels
            for (const channel of client.subscribedChannels) {
                this.storage.unsubscribe(client, channel);
            }
            
            this.clients.delete(clientId);
        }
    }

    // Start metrics collection
    startMetricsCollection() {
        setInterval(() => {
            this.stats.uptime = Date.now() - this.stats.startTime;
            
            // Log basic stats every 30 seconds
            if (this.stats.uptime % 30000 < 1000) {
                this.logStats();
            }
        }, 1000);
    }

    // Log server statistics
    logStats() {
        const memUsage = process.memoryUsage();
        const dbInfo = this.storage.info();
        
        console.log('=== MiniRedis Stats ===');
        console.log(`Uptime: ${Math.floor(this.stats.uptime / 1000)}s`);
        console.log(`Connections: ${this.clients.size} active, ${this.stats.totalConnections} total`);
        console.log(`Commands: ${this.stats.totalCommands} total`);
        console.log(`Keys: ${dbInfo.keyspace.keys}`);
        console.log(`Memory: ${Math.round(memUsage.heapUsed / 1024 / 1024)}MB heap`);
        
        if (this.cluster) {
            const clusterStats = this.cluster.getStats();
            console.log(`Cluster: ${clusterStats.totalNodes} nodes, state: ${clusterStats.state}`);
        }
        
        if (this.replicationManager) {
            const replInfo = this.replicationManager.getReplicationInfo();
            console.log(`Replication: ${replInfo.role}, slaves: ${replInfo.slaves.length}`);
        }
        
        console.log('=====================');
    }

    // Get comprehensive server info
    getServerInfo() {
        const memUsage = process.memoryUsage();
        const storageInfo = this.storage.info();
        
        return {
            server: {
                version: '1.0.0',
                nodeId: this.config.nodeId,
                uptime: this.stats.uptime,
                role: this.replicationManager?.role || 'master',
                port: this.config.port,
                host: this.config.host
            },
            clients: {
                connected: this.clients.size,
                total: this.stats.totalConnections,
                maxClients: this.config.maxClients
            },
            memory: {
                used: memUsage.heapUsed,
                rss: memUsage.rss,
                peak: memUsage.heapTotal
            },
            stats: {
                totalCommands: this.stats.totalCommands,
                commandsPerSec: this.calculateCommandsPerSecond()
            },
            keyspace: storageInfo.keyspace,
            cluster: this.cluster ? this.cluster.getStats() : null,
            replication: this.replicationManager ? this.replicationManager.getReplicationInfo() : null,
            failover: this.failoverManager ? this.failoverManager.getFailoverStatus() : null,
            persistence: this.persistenceManager ? this.persistenceManager.getStats() : null
        };
    }

    // Calculate commands per second
    calculateCommandsPerSecond() {
        const uptimeSeconds = this.stats.uptime / 1000;
        return uptimeSeconds > 0 ? Math.round(this.stats.totalCommands / uptimeSeconds) : 0;
    }

    // Graceful shutdown
    async shutdown() {
        console.log('Shutting down MiniRedis server...');
        
        this.isRunning = false;

        // Close all client connections
        for (const client of this.clients.values()) {
            client.socket.end();
        }

        // Stop cluster
        if (this.cluster) {
            await this.cluster.leave();
        }

        // Stop replication
        if (this.replicationManager) {
            await this.replicationManager.stop();
        }

        // Stop failover manager
        if (this.failoverManager) {
            this.failoverManager.stop();
        }

        // Stop persistence and flush data
        if (this.persistenceManager) {
            await this.persistenceManager.stop();
        }

        // Close main server
        if (this.server) {
            await new Promise((resolve) => {
                this.server.close(resolve);
            });
        }

        console.log('MiniRedis server stopped');
    }

    // Health check endpoint
    getHealthStatus() {
        const health = {
            status: this.isRunning ? 'healthy' : 'unhealthy',
            timestamp: Date.now(),
            components: {}
        };

        // Storage health
        health.components.storage = {
            status: 'healthy',
            keys: this.storage.dbsize(),
            memory: process.memoryUsage().heapUsed
        };

        // Cluster health
        if (this.cluster) {
            const clusterHealth = this.cluster.getHealthMetrics();
            health.components.cluster = {
                status: clusterHealth.isHealthy ? 'healthy' : 'unhealthy',
                nodes: clusterHealth.totalNodes,
                healthyNodes: clusterHealth.healthyNodes
            };
        }

        // Replication health
        if (this.replicationManager) {
            health.components.replication = {
                status: this.replicationManager.isReplicationHealthy() ? 'healthy' : 'unhealthy',
                role: this.replicationManager.role,
                slaves: this.replicationManager.slaves.size
            };
        }

        // Persistence health
        if (this.persistenceManager) {
            const persistenceHealth = this.persistenceManager.getHealth();
            health.components.persistence = {
                status: (persistenceHealth.aofHealth.healthy && persistenceHealth.snapshotHealth.healthy) ? 'healthy' : 'unhealthy',
                aof: persistenceHealth.aofHealth,
                snapshot: persistenceHealth.snapshotHealth
            };
        }

        return health;
    }

    // Performance monitoring
    getPerformanceMetrics() {
        const now = Date.now();
        const uptimeSeconds = (now - this.stats.startTime) / 1000;

        return {
            timestamp: now,
            uptime: uptimeSeconds,
            commandsPerSecond: this.calculateCommandsPerSecond(),
            connectionsPerSecond: this.stats.totalConnections / uptimeSeconds,
            memoryUsage: process.memoryUsage(),
            cpuUsage: process.cpuUsage(),
            networkStats: this.getNetworkStats(),
            clusterStats: this.cluster ? this.cluster.getStats() : null,
            replicationLag: this.replicationManager ? this.replicationManager.getReplicationLag() : null
        };
    }

    // Get network statistics
    getNetworkStats() {
        return {
            activeConnections: this.clients.size,
            totalConnections: this.stats.totalConnections,
            totalCommands: this.stats.totalCommands,
            clusterConnections: this.cluster ? this.cluster.connections.size : 0
        };
    }

    // Configuration management
    updateConfig(newConfig) {
        // Update configurable settings
        if (newConfig.maxClients) {
            this.config.maxClients = newConfig.maxClients;
        }

        if (newConfig.timeout) {
            this.config.timeout = newConfig.timeout;
        }

        // Update persistence settings
        if (this.persistenceManager && newConfig.persistence) {
            this.persistenceManager.configurePersistence(newConfig.persistence);
        }

        console.log('Configuration updated');
    }

    // Manual operations
    async flushAll() {
        console.log('Flushing all data...');
        const result = this.storage.flushall();
        
        if (this.persistenceManager) {
            await this.persistenceManager.forceSnapshot();
        }
        
        return result;
    }

    async saveSnapshot() {
        if (this.persistenceManager) {
            await this.persistenceManager.forceSnapshot();
            return 'Background saving started';
        }
        return 'Persistence not enabled';
    }

    async rewriteAOF() {
        if (this.persistenceManager) {
            await this.persistenceManager.rewriteAOF();
            return 'Background append only file rewriting started';
        }
        return 'AOF not enabled';
    }
}

// Command line interface
async function main() {
    const args = process.argv.slice(2);
    const config = {};

    // Parse command line arguments
    for (let i = 0; i < args.length; i += 2) {
        const key = args[i];
        const value = args[i + 1];

        switch (key) {
            case '--port':
                config.port = parseInt(value, 10);
                break;
            case '--host':
                config.host = value;
                break;
            case '--cluster':
                config.cluster = value === 'true';
                break;
            case '--node-id':
                config.nodeId = value;
                break;
            case '--seed-nodes':
                config.seedNodes = value.split(',').map(node => {
                    const [host, port] = node.split(':');
                    return { host, port: parseInt(port, 10) };
                });
                break;
            case '--data-dir':
                config.dataDir = value;
                break;
        }
    }

    const server = new MiniRedisServer(config);

    // Handle graceful shutdown
    process.on('SIGTERM', async () => {
        await server.shutdown();
        process.exit(0);
    });

    process.on('SIGINT', async () => {
        await server.shutdown();
        process.exit(0);
    });

    try {
        await server.start();
    } catch (error) {
        console.error('Failed to start server:', error);
        process.exit(1);
    }
}

// Export for use as module
module.exports = MiniRedisServer;

// Run if this file is executed directly
if (require.main === module) {
    main().catch(error => {
        console.error('Server error:', error);
        process.exit(1);
    });
}
