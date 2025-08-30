/**
 * Redis Command Processor
 * Handles parsing and execution of Redis commands
 */

class CommandProcessor {
    constructor(storage, cluster = null, replicationManager = null) {
        this.storage = storage;
        this.cluster = cluster;
        this.replicationManager = replicationManager;
        
        // Command handlers
        this.commands = {
            // === Connection ===
            'PING': this.ping.bind(this),
            'ECHO': this.echo.bind(this),
            'AUTH': this.auth.bind(this),
            'SELECT': this.select.bind(this),
            'QUIT': this.quit.bind(this),

            // === Strings ===
            'SET': this.set.bind(this),
            'GET': this.get.bind(this),
            'DEL': this.del.bind(this),
            'EXISTS': this.exists.bind(this),
            'EXPIRE': this.expire.bind(this),
            'TTL': this.ttl.bind(this),
            'INCR': this.incr.bind(this),
            'DECR': this.decr.bind(this),
            'INCRBY': this.incrby.bind(this),
            'DECRBY': this.decrby.bind(this),
            'APPEND': this.append.bind(this),
            'STRLEN': this.strlen.bind(this),

            // === Hashes ===
            'HSET': this.hset.bind(this),
            'HGET': this.hget.bind(this),
            'HGETALL': this.hgetall.bind(this),
            'HDEL': this.hdel.bind(this),
            'HEXISTS': this.hexists.bind(this),
            'HKEYS': this.hkeys.bind(this),
            'HVALS': this.hvals.bind(this),
            'HLEN': this.hlen.bind(this),

            // === Lists ===
            'LPUSH': this.lpush.bind(this),
            'RPUSH': this.rpush.bind(this),
            'LPOP': this.lpop.bind(this),
            'RPOP': this.rpop.bind(this),
            'LRANGE': this.lrange.bind(this),
            'LLEN': this.llen.bind(this),
            'LINDEX': this.lindex.bind(this),

            // === Sets ===
            'SADD': this.sadd.bind(this),
            'SREM': this.srem.bind(this),
            'SMEMBERS': this.smembers.bind(this),
            'SISMEMBER': this.sismember.bind(this),
            'SCARD': this.scard.bind(this),
            'SUNION': this.sunion.bind(this),
            'SINTER': this.sinter.bind(this),

            // === Sorted Sets ===
            'ZADD': this.zadd.bind(this),
            'ZREM': this.zrem.bind(this),
            'ZRANGE': this.zrange.bind(this),
            'ZREVRANGE': this.zrevrange.bind(this),
            'ZSCORE': this.zscore.bind(this),
            'ZCARD': this.zcard.bind(this),

            // === PubSub ===
            'PUBLISH': this.publish.bind(this),
            'SUBSCRIBE': this.subscribe.bind(this),
            'UNSUBSCRIBE': this.unsubscribe.bind(this),

            // === Server ===
            'INFO': this.info.bind(this),
            'DBSIZE': this.dbsize.bind(this),
            'FLUSHALL': this.flushall.bind(this),
            'KEYS': this.keys.bind(this),
            'TYPE': this.type.bind(this),

            // === Cluster ===
            'CLUSTER': this.cluster_cmd.bind(this)
        };
    }

    async execute(command, client = null) {
        if (!Array.isArray(command) || command.length === 0) {
            throw new Error('Invalid command format');
        }

        const cmdName = command[0].toString().toUpperCase();
        const args = command.slice(1);

        // Check if command exists
        if (!this.commands[cmdName]) {
            throw new Error(`ERR unknown command '${cmdName}'`);
        }

        // Check if this is a write command and we need to route it
        const isWriteCommand = this.isWriteCommand(cmdName);
        
        if (this.cluster && isWriteCommand) {
            const key = this.extractKey(cmdName, args);
            if (key && !this.cluster.isResponsibleForKey(key)) {
                // Route to correct node
                return await this.cluster.routeCommand(command, key);
            }
        }

        try {
            const result = await this.commands[cmdName](args, client);
            
            // Replicate write commands
            if (this.replicationManager && isWriteCommand) {
                this.replicationManager.replicateCommand(command);
            }
            
            return result;
        } catch (error) {
            throw new Error(`ERR ${error.message}`);
        }
    }

    isWriteCommand(cmdName) {
        const writeCommands = [
            'SET', 'DEL', 'EXPIRE', 'INCR', 'DECR', 'INCRBY', 'DECRBY', 'APPEND',
            'HSET', 'HDEL', 'LPUSH', 'RPUSH', 'LPOP', 'RPOP',
            'SADD', 'SREM', 'ZADD', 'ZREM', 'FLUSHALL'
        ];
        return writeCommands.includes(cmdName);
    }

    extractKey(cmdName, args) {
        // Most commands have key as first argument
        const keyCommands = [
            'SET', 'GET', 'DEL', 'EXISTS', 'EXPIRE', 'TTL', 'INCR', 'DECR', 'INCRBY', 'DECRBY',
            'HSET', 'HGET', 'HGETALL', 'HDEL', 'HEXISTS', 'HKEYS', 'HVALS', 'HLEN',
            'LPUSH', 'RPUSH', 'LPOP', 'RPOP', 'LRANGE', 'LLEN', 'LINDEX',
            'SADD', 'SREM', 'SMEMBERS', 'SISMEMBER', 'SCARD',
            'ZADD', 'ZREM', 'ZRANGE', 'ZREVRANGE', 'ZSCORE', 'ZCARD'
        ];
        
        if (keyCommands.includes(cmdName) && args.length > 0) {
            return args[0];
        }
        
        return null;
    }

    // === Command Implementations ===

    // Connection commands
    async ping(args) {
        return args.length > 0 ? args[0] : 'PONG';
    }

    async echo(args) {
        return args[0] || '';
    }

    async auth(args) {
        // Simple auth implementation
        return 'OK';
    }

    async select(args) {
        // Database selection (simplified)
        return 'OK';
    }

    async quit() {
        return 'OK';
    }

    // String commands
    async set(args) {
        if (args.length < 2) throw new Error('wrong number of arguments for SET');
        
        const key = args[0];
        const value = args[1];
        let ttl = null;
        
        // Parse optional TTL arguments
        for (let i = 2; i < args.length; i += 2) {
            if (args[i].toUpperCase() === 'EX' && args[i + 1]) {
                ttl = parseInt(args[i + 1], 10);
            }
        }
        
        return this.storage.set(key, value, ttl);
    }

    async get(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for GET');
        return this.storage.get(args[0]);
    }

    async del(args) {
        if (args.length === 0) throw new Error('wrong number of arguments for DEL');
        let deleted = 0;
        for (const key of args) {
            deleted += this.storage.delete(key);
        }
        return deleted;
    }

    async exists(args) {
        if (args.length === 0) throw new Error('wrong number of arguments for EXISTS');
        let count = 0;
        for (const key of args) {
            if (this.storage.exists(key)) count++;
        }
        return count;
    }

    async expire(args) {
        if (args.length !== 2) throw new Error('wrong number of arguments for EXPIRE');
        return this.storage.expire(args[0], parseInt(args[1], 10));
    }

    async ttl(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for TTL');
        return this.storage.ttl(args[0]);
    }

    async incr(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for INCR');
        return this.storage.incr(args[0]);
    }

    async decr(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for DECR');
        return this.storage.decr(args[0]);
    }

    async incrby(args) {
        if (args.length !== 2) throw new Error('wrong number of arguments for INCRBY');
        return this.storage.incrby(args[0], parseInt(args[1], 10));
    }

    async decrby(args) {
        if (args.length !== 2) throw new Error('wrong number of arguments for DECRBY');
        return this.storage.incrby(args[0], -parseInt(args[1], 10));
    }

    async append(args) {
        if (args.length !== 2) throw new Error('wrong number of arguments for APPEND');
        const current = this.storage.get(args[0]) || '';
        const newValue = current + args[1];
        this.storage.set(args[0], newValue);
        return newValue.length;
    }

    async strlen(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for STRLEN');
        const value = this.storage.get(args[0]);
        return value ? value.length : 0;
    }

    // Hash commands
    async hset(args) {
        if (args.length < 3) throw new Error('wrong number of arguments for HSET');
        return this.storage.hset(args[0], args[1], args[2]);
    }

    async hget(args) {
        if (args.length !== 2) throw new Error('wrong number of arguments for HGET');
        return this.storage.hget(args[0], args[1]);
    }

    async hgetall(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for HGETALL');
        return this.storage.hgetall(args[0]);
    }

    async hdel(args) {
        if (args.length < 2) throw new Error('wrong number of arguments for HDEL');
        return this.storage.hdel(args[0], args[1]);
    }

    async hexists(args) {
        if (args.length !== 2) throw new Error('wrong number of arguments for HEXISTS');
        const hash = this.storage.data.get(args[0]);
        if (!hash || this.storage.types.get(args[0]) !== 'hash') return 0;
        return hash.has(args[1]) ? 1 : 0;
    }

    async hkeys(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for HKEYS');
        const hash = this.storage.data.get(args[0]);
        if (!hash || this.storage.types.get(args[0]) !== 'hash') return [];
        return Array.from(hash.keys());
    }

    async hvals(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for HVALS');
        const hash = this.storage.data.get(args[0]);
        if (!hash || this.storage.types.get(args[0]) !== 'hash') return [];
        return Array.from(hash.values());
    }

    async hlen(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for HLEN');
        const hash = this.storage.data.get(args[0]);
        if (!hash || this.storage.types.get(args[0]) !== 'hash') return 0;
        return hash.size;
    }

    // List commands
    async lpush(args) {
        if (args.length < 2) throw new Error('wrong number of arguments for LPUSH');
        return this.storage.lpush(args[0], ...args.slice(1));
    }

    async rpush(args) {
        if (args.length < 2) throw new Error('wrong number of arguments for RPUSH');
        return this.storage.rpush(args[0], ...args.slice(1));
    }

    async lpop(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for LPOP');
        return this.storage.lpop(args[0]);
    }

    async rpop(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for RPOP');
        return this.storage.rpop(args[0]);
    }

    async lrange(args) {
        if (args.length !== 3) throw new Error('wrong number of arguments for LRANGE');
        return this.storage.lrange(args[0], parseInt(args[1], 10), parseInt(args[2], 10));
    }

    async llen(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for LLEN');
        const list = this.storage.data.get(args[0]);
        if (!list || this.storage.types.get(args[0]) !== 'list') return 0;
        return list.length;
    }

    async lindex(args) {
        if (args.length !== 2) throw new Error('wrong number of arguments for LINDEX');
        const list = this.storage.data.get(args[0]);
        if (!list || this.storage.types.get(args[0]) !== 'list') return null;
        const index = parseInt(args[1], 10);
        return list[index >= 0 ? index : list.length + index] || null;
    }

    // Set commands
    async sadd(args) {
        if (args.length < 2) throw new Error('wrong number of arguments for SADD');
        return this.storage.sadd(args[0], ...args.slice(1));
    }

    async srem(args) {
        if (args.length < 2) throw new Error('wrong number of arguments for SREM');
        return this.storage.srem(args[0], ...args.slice(1));
    }

    async smembers(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for SMEMBERS');
        return this.storage.smembers(args[0]);
    }

    async sismember(args) {
        if (args.length !== 2) throw new Error('wrong number of arguments for SISMEMBER');
        return this.storage.sismember(args[0], args[1]);
    }

    async scard(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for SCARD');
        const set = this.storage.data.get(args[0]);
        if (!set || this.storage.types.get(args[0]) !== 'set') return 0;
        return set.size;
    }

    async sunion(args) {
        if (args.length === 0) throw new Error('wrong number of arguments for SUNION');
        const result = new Set();
        for (const key of args) {
            const set = this.storage.data.get(key);
            if (set && this.storage.types.get(key) === 'set') {
                for (const member of set) {
                    result.add(member);
                }
            }
        }
        return Array.from(result);
    }

    async sinter(args) {
        if (args.length === 0) throw new Error('wrong number of arguments for SINTER');
        let result = this.storage.smembers(args[0]);
        
        for (let i = 1; i < args.length; i++) {
            const set = this.storage.smembers(args[i]);
            result = result.filter(member => set.includes(member));
        }
        
        return result;
    }

    // Sorted Set commands
    async zadd(args) {
        if (args.length < 3) throw new Error('wrong number of arguments for ZADD');
        return this.storage.zadd(args[0], args[1], args[2]);
    }

    async zrem(args) {
        if (args.length < 2) throw new Error('wrong number of arguments for ZREM');
        return this.storage.zrem(args[0], args[1]);
    }

    async zrange(args) {
        if (args.length < 3) throw new Error('wrong number of arguments for ZRANGE');
        const withScores = args.includes('WITHSCORES');
        return this.storage.zrange(args[0], parseInt(args[1], 10), parseInt(args[2], 10), withScores);
    }

    async zrevrange(args) {
        if (args.length < 3) throw new Error('wrong number of arguments for ZREVRANGE');
        const withScores = args.includes('WITHSCORES');
        const result = this.storage.zrange(args[0], parseInt(args[1], 10), parseInt(args[2], 10), withScores);
        return Array.isArray(result) ? result.reverse() : result;
    }

    async zscore(args) {
        if (args.length !== 2) throw new Error('wrong number of arguments for ZSCORE');
        return this.storage.zscore(args[0], args[1]);
    }

    async zcard(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for ZCARD');
        const zset = this.storage.data.get(args[0]);
        if (!zset || this.storage.types.get(args[0]) !== 'zset') return 0;
        return zset.size;
    }

    // PubSub commands
    async publish(args) {
        if (args.length !== 2) throw new Error('wrong number of arguments for PUBLISH');
        return this.storage.publish(args[0], args[1]);
    }

    async subscribe(args, client) {
        if (args.length === 0) throw new Error('wrong number of arguments for SUBSCRIBE');
        if (!client) throw new Error('SUBSCRIBE requires client context');
        
        for (const channel of args) {
            this.storage.subscribe(client, channel);
        }
        
        return args.length;
    }

    async unsubscribe(args, client) {
        if (!client) throw new Error('UNSUBSCRIBE requires client context');
        
        if (args.length === 0) {
            // Unsubscribe from all channels
            const channels = this.storage.subscribers.get(client) || new Set();
            for (const channel of channels) {
                this.storage.unsubscribe(client, channel);
            }
            return channels.size;
        }
        
        for (const channel of args) {
            this.storage.unsubscribe(client, channel);
        }
        
        return args.length;
    }

    // Server commands
    async info(args) {
        return this.storage.info();
    }

    async dbsize() {
        return this.storage.dbsize();
    }

    async flushall() {
        return this.storage.flushall();
    }

    async keys(args) {
        const pattern = args[0] || '*';
        return this.storage.keys(pattern);
    }

    async type(args) {
        if (args.length !== 1) throw new Error('wrong number of arguments for TYPE');
        if (!this.storage.exists(args[0])) return 'none';
        return this.storage.types.get(args[0]) || 'string';
    }

    // Cluster commands
    async cluster_cmd(args) {
        if (!this.cluster) {
            throw new Error('This instance has cluster support disabled');
        }

        const subcommand = (args[0] || '').toUpperCase();
        
        switch (subcommand) {
            case 'NODES':
                return this.cluster.getNodes();
            case 'INFO':
                return this.cluster.getClusterInfo();
            case 'KEYSLOT':
                if (args.length !== 2) throw new Error('wrong number of arguments for CLUSTER KEYSLOT');
                return this.cluster.getKeySlot(args[1]);
            case 'SLOTS':
                return this.cluster.getSlots();
            default:
                throw new Error(`Unknown CLUSTER subcommand: ${subcommand}`);
        }
    }
}

module.exports = CommandProcessor;
