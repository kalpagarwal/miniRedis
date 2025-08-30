const net = require('net');
const RESPParser = require('../protocol/resp');

/**
 * MiniRedis Client - Client library for connecting to MiniRedis
 */
class MiniRedisClient {
    constructor(options = {}) {
        this.host = options.host || 'localhost';
        this.port = options.port || 6379;
        this.connectionTimeout = options.connectionTimeout || 5000;
        this.commandTimeout = options.commandTimeout || 30000;
        
        this.socket = null;
        this.parser = new RESPParser();
        this.connected = false;
        this.connecting = false;
        
        // Command queue and response handling
        this.commandQueue = [];
        this.pendingCommands = new Map();
        this.commandId = 0;
        
        // Subscription handling
        this.subscriptions = new Map();
        this.isSubscribed = false;
        
        // Connection pooling for cluster
        this.nodeConnections = new Map();
    }

    // Connect to the Redis server
    async connect() {
        if (this.connected || this.connecting) {
            return;
        }

        this.connecting = true;

        return new Promise((resolve, reject) => {
            this.socket = net.createConnection(this.port, this.host);
            
            const timeout = setTimeout(() => {
                reject(new Error('Connection timeout'));
            }, this.connectionTimeout);

            this.socket.on('connect', () => {
                clearTimeout(timeout);
                this.connected = true;
                this.connecting = false;
                console.log(`Connected to MiniRedis at ${this.host}:${this.port}`);
                resolve();
            });

            this.socket.on('data', (data) => {
                this.handleResponse(data);
            });

            this.socket.on('error', (error) => {
                clearTimeout(timeout);
                this.connecting = false;
                this.connected = false;
                console.error('Connection error:', error);
                reject(error);
            });

            this.socket.on('close', () => {
                this.connected = false;
                this.connecting = false;
                console.log('Connection closed');
                
                // Reject all pending commands
                for (const [id, command] of this.pendingCommands) {
                    command.reject(new Error('Connection closed'));
                }
                this.pendingCommands.clear();
            });
        });
    }

    // Handle server responses
    handleResponse(data) {
        try {
            const responses = this.parser.parse(data);
            
            for (const response of responses) {
                if (this.isSubscribed && Array.isArray(response)) {
                    // Handle subscription messages
                    this.handleSubscriptionMessage(response);
                } else {
                    // Handle command responses
                    this.handleCommandResponse(response);
                }
            }
        } catch (error) {
            console.error('Failed to parse response:', error);
        }
    }

    // Handle subscription messages
    handleSubscriptionMessage(message) {
        if (message.length >= 3) {
            const [type, channel, data] = message;
            
            if (type === 'message') {
                const callback = this.subscriptions.get(channel);
                if (callback) {
                    callback(channel, data);
                }
            }
        }
    }

    // Handle command responses
    handleCommandResponse(response) {
        if (this.pendingCommands.size === 0) {
            return;
        }

        // Get the oldest pending command
        const [commandId, command] = this.pendingCommands.entries().next().value;
        this.pendingCommands.delete(commandId);

        if (response instanceof Error) {
            command.reject(response);
        } else {
            command.resolve(response);
        }
    }

    // Send a command to the server
    async sendCommand(command, ...args) {
        if (!this.connected) {
            await this.connect();
        }

        const fullCommand = [command, ...args];
        const commandId = ++this.commandId;

        return new Promise((resolve, reject) => {
            const timeout = setTimeout(() => {
                this.pendingCommands.delete(commandId);
                reject(new Error('Command timeout'));
            }, this.commandTimeout);

            this.pendingCommands.set(commandId, {
                resolve: (result) => {
                    clearTimeout(timeout);
                    resolve(result);
                },
                reject: (error) => {
                    clearTimeout(timeout);
                    reject(error);
                }
            });

            const encoded = RESPParser.encode(fullCommand);
            this.socket.write(encoded);
        });
    }

    // === Basic Commands ===

    async ping(message = null) {
        return message ? await this.sendCommand('PING', message) : await this.sendCommand('PING');
    }

    async echo(message) {
        return await this.sendCommand('ECHO', message);
    }

    // === String Commands ===

    async set(key, value, options = {}) {
        const args = [key, value];
        if (options.ex) {
            args.push('EX', options.ex);
        }
        return await this.sendCommand('SET', ...args);
    }

    async get(key) {
        return await this.sendCommand('GET', key);
    }

    async del(...keys) {
        return await this.sendCommand('DEL', ...keys);
    }

    async exists(...keys) {
        return await this.sendCommand('EXISTS', ...keys);
    }

    async expire(key, seconds) {
        return await this.sendCommand('EXPIRE', key, seconds);
    }

    async ttl(key) {
        return await this.sendCommand('TTL', key);
    }

    async incr(key) {
        return await this.sendCommand('INCR', key);
    }

    async decr(key) {
        return await this.sendCommand('DECR', key);
    }

    async incrby(key, increment) {
        return await this.sendCommand('INCRBY', key, increment);
    }

    // === Hash Commands ===

    async hset(key, field, value) {
        return await this.sendCommand('HSET', key, field, value);
    }

    async hget(key, field) {
        return await this.sendCommand('HGET', key, field);
    }

    async hgetall(key) {
        return await this.sendCommand('HGETALL', key);
    }

    async hdel(key, field) {
        return await this.sendCommand('HDEL', key, field);
    }

    async hexists(key, field) {
        return await this.sendCommand('HEXISTS', key, field);
    }

    async hkeys(key) {
        return await this.sendCommand('HKEYS', key);
    }

    async hvals(key) {
        return await this.sendCommand('HVALS', key);
    }

    // === List Commands ===

    async lpush(key, ...values) {
        return await this.sendCommand('LPUSH', key, ...values);
    }

    async rpush(key, ...values) {
        return await this.sendCommand('RPUSH', key, ...values);
    }

    async lpop(key) {
        return await this.sendCommand('LPOP', key);
    }

    async rpop(key) {
        return await this.sendCommand('RPOP', key);
    }

    async lrange(key, start, stop) {
        return await this.sendCommand('LRANGE', key, start, stop);
    }

    async llen(key) {
        return await this.sendCommand('LLEN', key);
    }

    // === Set Commands ===

    async sadd(key, ...members) {
        return await this.sendCommand('SADD', key, ...members);
    }

    async srem(key, ...members) {
        return await this.sendCommand('SREM', key, ...members);
    }

    async smembers(key) {
        return await this.sendCommand('SMEMBERS', key);
    }

    async sismember(key, member) {
        return await this.sendCommand('SISMEMBER', key, member);
    }

    async scard(key) {
        return await this.sendCommand('SCARD', key);
    }

    // === Sorted Set Commands ===

    async zadd(key, score, member) {
        return await this.sendCommand('ZADD', key, score, member);
    }

    async zrem(key, member) {
        return await this.sendCommand('ZREM', key, member);
    }

    async zrange(key, start, stop, withScores = false) {
        const args = [key, start, stop];
        if (withScores) args.push('WITHSCORES');
        return await this.sendCommand('ZRANGE', ...args);
    }

    async zscore(key, member) {
        return await this.sendCommand('ZSCORE', key, member);
    }

    async zcard(key) {
        return await this.sendCommand('ZCARD', key);
    }

    // === PubSub Commands ===

    async publish(channel, message) {
        return await this.sendCommand('PUBLISH', channel, message);
    }

    async subscribe(channel, callback) {
        this.subscriptions.set(channel, callback);
        this.isSubscribed = true;
        return await this.sendCommand('SUBSCRIBE', channel);
    }

    async unsubscribe(channel) {
        this.subscriptions.delete(channel);
        if (this.subscriptions.size === 0) {
            this.isSubscribed = false;
        }
        return await this.sendCommand('UNSUBSCRIBE', channel);
    }

    // === Server Commands ===

    async info() {
        const result = await this.sendCommand('INFO');
        
        // Convert RESP array format back to object structure
        if (Array.isArray(result)) {
            const info = {};
            for (let i = 0; i < result.length; i += 2) {
                const section = result[i];
                const values = result[i + 1];
                
                if (Array.isArray(values)) {
                    info[section] = {};
                    for (let j = 0; j < values.length; j += 2) {
                        info[section][values[j]] = values[j + 1];
                    }
                } else {
                    info[section] = values;
                }
            }
            return info;
        }
        
        return result;
    }

    async dbsize() {
        return await this.sendCommand('DBSIZE');
    }

    async flushall() {
        return await this.sendCommand('FLUSHALL');
    }

    async keys(pattern = '*') {
        return await this.sendCommand('KEYS', pattern);
    }

    async type(key) {
        return await this.sendCommand('TYPE', key);
    }

    // === Cluster Commands ===

    async clusterNodes() {
        return await this.sendCommand('CLUSTER', 'NODES');
    }

    async clusterInfo() {
        return await this.sendCommand('CLUSTER', 'INFO');
    }

    async clusterKeyslot(key) {
        return await this.sendCommand('CLUSTER', 'KEYSLOT', key);
    }

    // === Utility Methods ===

    // Execute multiple commands in pipeline
    async pipeline(commands) {
        const promises = [];
        
        for (const [command, ...args] of commands) {
            promises.push(this.sendCommand(command, ...args));
        }
        
        return await Promise.all(promises);
    }

    // Execute transaction (simplified)
    async multi(commands) {
        // For now, just execute commands in sequence
        // Real Redis MULTI/EXEC would be more complex
        const results = [];
        
        for (const [command, ...args] of commands) {
            try {
                const result = await this.sendCommand(command, ...args);
                results.push(result);
            } catch (error) {
                results.push(error);
            }
        }
        
        return results;
    }

    // Disconnect from server
    async disconnect() {
        if (this.socket) {
            await this.sendCommand('QUIT');
            this.socket.end();
        }
        
        // Close all node connections
        for (const connection of this.nodeConnections.values()) {
            connection.end();
        }
        this.nodeConnections.clear();
        
        this.connected = false;
        console.log('Disconnected from MiniRedis');
    }

    // Get connection status
    getStatus() {
        return {
            connected: this.connected,
            host: this.host,
            port: this.port,
            subscribed: this.isSubscribed,
            subscriptions: Array.from(this.subscriptions.keys()),
            pendingCommands: this.pendingCommands.size
        };
    }

    // Handle cluster redirects
    async handleClusterRedirect(error, command, args) {
        if (error.startsWith('MOVED')) {
            const parts = error.split(' ');
            const slot = parseInt(parts[1], 10);
            const [newHost, newPort] = parts[2].split(':');
            
            console.log(`Redirecting to ${newHost}:${newPort} for slot ${slot}`);
            
            // Connect to the correct node
            const nodeKey = `${newHost}:${newPort}`;
            let nodeConnection = this.nodeConnections.get(nodeKey);
            
            if (!nodeConnection) {
                nodeConnection = new MiniRedisClient({ 
                    host: newHost, 
                    port: parseInt(newPort, 10) 
                });
                await nodeConnection.connect();
                this.nodeConnections.set(nodeKey, nodeConnection);
            }
            
            // Retry command on correct node
            return await nodeConnection.sendCommand(command, ...args);
        }
        
        throw new Error(error);
    }

    // Batch operations for better performance
    async mset(keyValuePairs) {
        const pipeline = [];
        for (let i = 0; i < keyValuePairs.length; i += 2) {
            pipeline.push(['SET', keyValuePairs[i], keyValuePairs[i + 1]]);
        }
        return await this.pipeline(pipeline);
    }

    async mget(keys) {
        const pipeline = keys.map(key => ['GET', key]);
        return await this.pipeline(pipeline);
    }

    // Lua script support (simplified)
    async eval(script, numKeys, ...args) {
        // For now, just return an error since we don't have Lua support
        throw new Error('Lua scripting not implemented');
    }

    // Monitor mode (simplified)
    monitor(callback) {
        // This would need special handling in the server
        console.log('Monitor mode not fully implemented');
    }
}

module.exports = MiniRedisClient;
