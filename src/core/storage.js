const EventEmitter = require('events');

class RedisStorage extends EventEmitter {
    constructor() {
        super();
        this.data = new Map(); // Main key-value store
        this.expiration = new Map(); // TTL tracking
        this.types = new Map(); // Track data types
        this.subscribers = new Map(); // PubSub subscribers
        this.channels = new Map(); // PubSub channels
        
        // Start TTL cleanup interval
        setInterval(() => this.cleanupExpired(), 1000);
    }

    // === Core Operations ===
    
    set(key, value, ttl = null) {
        this.data.set(key, value);
        this.types.set(key, 'string');
        
        if (ttl) {
            this.expiration.set(key, Date.now() + ttl * 1000);
        } else {
            this.expiration.delete(key);
        }
        
        this.emit('keyChanged', { key, operation: 'SET', value });
        return 'OK';
    }

    get(key) {
        if (this.isExpired(key)) {
            this.delete(key);
            return null;
        }
        return this.data.get(key) || null;
    }

    delete(key) {
        const existed = this.data.has(key);
        this.data.delete(key);
        this.expiration.delete(key);
        this.types.delete(key);
        
        if (existed) {
            this.emit('keyChanged', { key, operation: 'DEL' });
        }
        
        return existed ? 1 : 0;
    }

    exists(key) {
        if (this.isExpired(key)) {
            this.delete(key);
            return false;
        }
        return this.data.has(key);
    }

    expire(key, seconds) {
        if (!this.exists(key)) return 0;
        this.expiration.set(key, Date.now() + seconds * 1000);
        return 1;
    }

    ttl(key) {
        if (!this.exists(key)) return -2;
        const expireTime = this.expiration.get(key);
        if (!expireTime) return -1;
        const remaining = Math.ceil((expireTime - Date.now()) / 1000);
        return remaining > 0 ? remaining : -2;
    }

    // === Hash Operations ===
    
    hset(key, field, value) {
        if (!this.exists(key)) {
            this.data.set(key, new Map());
            this.types.set(key, 'hash');
        }
        
        if (this.types.get(key) !== 'hash') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const hash = this.data.get(key);
        const isNew = !hash.has(field);
        hash.set(field, value);
        
        this.emit('keyChanged', { key, operation: 'HSET', field, value });
        return isNew ? 1 : 0;
    }

    hget(key, field) {
        if (!this.exists(key)) return null;
        if (this.types.get(key) !== 'hash') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const hash = this.data.get(key);
        return hash.get(field) || null;
    }

    hgetall(key) {
        if (!this.exists(key)) return {};
        if (this.types.get(key) !== 'hash') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const hash = this.data.get(key);
        const result = {};
        for (const [field, value] of hash) {
            result[field] = value;
        }
        return result;
    }

    hdel(key, field) {
        if (!this.exists(key)) return 0;
        if (this.types.get(key) !== 'hash') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const hash = this.data.get(key);
        const deleted = hash.delete(field);
        
        if (hash.size === 0) {
            this.delete(key);
        }
        
        if (deleted) {
            this.emit('keyChanged', { key, operation: 'HDEL', field });
        }
        
        return deleted ? 1 : 0;
    }

    // === List Operations ===
    
    lpush(key, ...values) {
        if (!this.exists(key)) {
            this.data.set(key, []);
            this.types.set(key, 'list');
        }
        
        if (this.types.get(key) !== 'list') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const list = this.data.get(key);
        list.unshift(...values);
        
        this.emit('keyChanged', { key, operation: 'LPUSH', values });
        return list.length;
    }

    rpush(key, ...values) {
        if (!this.exists(key)) {
            this.data.set(key, []);
            this.types.set(key, 'list');
        }
        
        if (this.types.get(key) !== 'list') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const list = this.data.get(key);
        list.push(...values);
        
        this.emit('keyChanged', { key, operation: 'RPUSH', values });
        return list.length;
    }

    lpop(key) {
        if (!this.exists(key)) return null;
        if (this.types.get(key) !== 'list') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const list = this.data.get(key);
        const value = list.shift();
        
        if (list.length === 0) {
            this.delete(key);
        }
        
        if (value !== undefined) {
            this.emit('keyChanged', { key, operation: 'LPOP', value });
        }
        
        return value || null;
    }

    rpop(key) {
        if (!this.exists(key)) return null;
        if (this.types.get(key) !== 'list') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const list = this.data.get(key);
        const value = list.pop();
        
        if (list.length === 0) {
            this.delete(key);
        }
        
        if (value !== undefined) {
            this.emit('keyChanged', { key, operation: 'RPOP', value });
        }
        
        return value || null;
    }

    lrange(key, start, stop) {
        if (!this.exists(key)) return [];
        if (this.types.get(key) !== 'list') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const list = this.data.get(key);
        const length = list.length;
        
        // Handle negative indices
        if (start < 0) start = Math.max(0, length + start);
        if (stop < 0) stop = Math.max(-1, length + stop);
        
        return list.slice(start, stop + 1);
    }

    // === Set Operations ===
    
    sadd(key, ...members) {
        if (!this.exists(key)) {
            this.data.set(key, new Set());
            this.types.set(key, 'set');
        }
        
        if (this.types.get(key) !== 'set') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const set = this.data.get(key);
        let added = 0;
        
        for (const member of members) {
            if (!set.has(member)) {
                set.add(member);
                added++;
            }
        }
        
        this.emit('keyChanged', { key, operation: 'SADD', members, added });
        return added;
    }

    srem(key, ...members) {
        if (!this.exists(key)) return 0;
        if (this.types.get(key) !== 'set') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const set = this.data.get(key);
        let removed = 0;
        
        for (const member of members) {
            if (set.delete(member)) {
                removed++;
            }
        }
        
        if (set.size === 0) {
            this.delete(key);
        }
        
        this.emit('keyChanged', { key, operation: 'SREM', members, removed });
        return removed;
    }

    smembers(key) {
        if (!this.exists(key)) return [];
        if (this.types.get(key) !== 'set') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        return Array.from(this.data.get(key));
    }

    sismember(key, member) {
        if (!this.exists(key)) return 0;
        if (this.types.get(key) !== 'set') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        return this.data.get(key).has(member) ? 1 : 0;
    }

    // === Sorted Set Operations ===
    
    zadd(key, score, member) {
        if (!this.exists(key)) {
            this.data.set(key, new Map());
            this.types.set(key, 'zset');
        }
        
        if (this.types.get(key) !== 'zset') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const zset = this.data.get(key);
        const isNew = !zset.has(member);
        zset.set(member, parseFloat(score));
        
        this.emit('keyChanged', { key, operation: 'ZADD', member, score });
        return isNew ? 1 : 0;
    }

    zrem(key, member) {
        if (!this.exists(key)) return 0;
        if (this.types.get(key) !== 'zset') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const zset = this.data.get(key);
        const removed = zset.delete(member);
        
        if (zset.size === 0) {
            this.delete(key);
        }
        
        if (removed) {
            this.emit('keyChanged', { key, operation: 'ZREM', member });
        }
        
        return removed ? 1 : 0;
    }

    zrange(key, start, stop, withScores = false) {
        if (!this.exists(key)) return [];
        if (this.types.get(key) !== 'zset') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const zset = this.data.get(key);
        const sorted = Array.from(zset.entries()).sort((a, b) => a[1] - b[1]);
        
        const length = sorted.length;
        if (start < 0) start = Math.max(0, length + start);
        if (stop < 0) stop = Math.max(-1, length + stop);
        
        const slice = sorted.slice(start, stop + 1);
        
        if (withScores) {
            return slice.flat();
        } else {
            return slice.map(([member]) => member);
        }
    }

    zscore(key, member) {
        if (!this.exists(key)) return null;
        if (this.types.get(key) !== 'zset') {
            throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
        }
        
        const zset = this.data.get(key);
        return zset.has(member) ? zset.get(member).toString() : null;
    }

    // === PubSub Operations ===
    
    publish(channel, message) {
        const subscribers = this.channels.get(channel) || new Set();
        let delivered = 0;
        
        for (const subscriber of subscribers) {
            try {
                subscriber.sendMessage(channel, message);
                delivered++;
            } catch (error) {
                // Remove failed subscriber
                this.unsubscribe(subscriber, channel);
            }
        }
        
        return delivered;
    }

    subscribe(subscriber, channel) {
        if (!this.channels.has(channel)) {
            this.channels.set(channel, new Set());
        }
        
        this.channels.get(channel).add(subscriber);
        
        if (!this.subscribers.has(subscriber)) {
            this.subscribers.set(subscriber, new Set());
        }
        
        this.subscribers.get(subscriber).add(channel);
    }

    unsubscribe(subscriber, channel) {
        if (this.channels.has(channel)) {
            this.channels.get(channel).delete(subscriber);
            if (this.channels.get(channel).size === 0) {
                this.channels.delete(channel);
            }
        }
        
        if (this.subscribers.has(subscriber)) {
            this.subscribers.get(subscriber).delete(channel);
            if (this.subscribers.get(subscriber).size === 0) {
                this.subscribers.delete(subscriber);
            }
        }
    }

    // === Utility Methods ===
    
    isExpired(key) {
        const expireTime = this.expiration.get(key);
        return expireTime && Date.now() > expireTime;
    }

    cleanupExpired() {
        const now = Date.now();
        const expiredKeys = [];
        
        for (const [key, expireTime] of this.expiration) {
            if (now > expireTime) {
                expiredKeys.push(key);
            }
        }
        
        for (const key of expiredKeys) {
            this.delete(key);
        }
    }

    keys(pattern = '*') {
        const regex = this.patternToRegex(pattern);
        const result = [];
        
        for (const key of this.data.keys()) {
            if (!this.isExpired(key) && regex.test(key)) {
                result.push(key);
            }
        }
        
        return result;
    }

    patternToRegex(pattern) {
        const escaped = pattern
            .replace(/[.+^${}()|[\]\\]/g, '\\$&')
            .replace(/\*/g, '.*')
            .replace(/\?/g, '.');
        return new RegExp(`^${escaped}$`);
    }

    flushall() {
        const keyCount = this.data.size;
        this.data.clear();
        this.expiration.clear();
        this.types.clear();
        this.emit('keyChanged', { operation: 'FLUSHALL' });
        return keyCount;
    }

    dbsize() {
        // Clean up expired keys first
        const now = Date.now();
        let activeKeys = 0;
        
        for (const [key, expireTime] of this.expiration) {
            if (expireTime && now > expireTime) {
                this.delete(key);
            }
        }
        
        return this.data.size;
    }

    info() {
        const keyCount = this.dbsize();
        const expiredCount = this.expiration.size;
        const channelCount = this.channels.size;
        const subscriberCount = this.subscribers.size;
        
        return {
            keyspace: {
                keys: keyCount,
                expires: expiredCount
            },
            pubsub: {
                channels: channelCount,
                subscribers: subscriberCount
            },
            memory: {
                used: process.memoryUsage().heapUsed,
                rss: process.memoryUsage().rss
            }
        };
    }

    // === Serialization for replication ===
    
    serialize() {
        const serializedData = {};
        for (const [key, value] of this.data) {
            const type = this.types.get(key);
            let serializedValue;
            
            switch (type) {
                case 'hash':
                    serializedValue = Object.fromEntries(value);
                    break;
                case 'list':
                    serializedValue = [...value];
                    break;
                case 'set':
                    serializedValue = [...value];
                    break;
                case 'zset':
                    serializedValue = Object.fromEntries(value);
                    break;
                default:
                    serializedValue = value;
            }
            
            serializedData[key] = {
                type,
                value: serializedValue,
                expiration: this.expiration.get(key)
            };
        }
        
        return JSON.stringify(serializedData);
    }

    deserialize(dataStr) {
        try {
            const serializedData = JSON.parse(dataStr);
            
            for (const [key, data] of Object.entries(serializedData)) {
                const { type, value, expiration } = data;
                
                switch (type) {
                    case 'hash':
                        this.data.set(key, new Map(Object.entries(value)));
                        break;
                    case 'list':
                        this.data.set(key, [...value]);
                        break;
                    case 'set':
                        this.data.set(key, new Set(value));
                        break;
                    case 'zset':
                        this.data.set(key, new Map(Object.entries(value)));
                        break;
                    default:
                        this.data.set(key, value);
                }
                
                this.types.set(key, type);
                if (expiration) {
                    this.expiration.set(key, expiration);
                }
            }
        } catch (error) {
            throw new Error(`Failed to deserialize data: ${error.message}`);
        }
    }

    // === Atomic Operations ===
    
    incr(key) {
        const current = this.get(key);
        if (current === null) {
            this.set(key, '1');
            return 1;
        }
        
        const num = parseInt(current, 10);
        if (isNaN(num)) {
            throw new Error('ERR value is not an integer or out of range');
        }
        
        const newValue = num + 1;
        this.set(key, newValue.toString());
        return newValue;
    }

    decr(key) {
        const current = this.get(key);
        if (current === null) {
            this.set(key, '-1');
            return -1;
        }
        
        const num = parseInt(current, 10);
        if (isNaN(num)) {
            throw new Error('ERR value is not an integer or out of range');
        }
        
        const newValue = num - 1;
        this.set(key, newValue.toString());
        return newValue;
    }

    incrby(key, increment) {
        const current = this.get(key);
        if (current === null) {
            this.set(key, increment.toString());
            return increment;
        }
        
        const num = parseInt(current, 10);
        if (isNaN(num)) {
            throw new Error('ERR value is not an integer or out of range');
        }
        
        const newValue = num + increment;
        this.set(key, newValue.toString());
        return newValue;
    }
}

module.exports = RedisStorage;
