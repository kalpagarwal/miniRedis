const RedisStorage = require('../src/core/storage');

describe('RedisStorage', () => {
    let storage;

    beforeEach(() => {
        storage = new RedisStorage();
    });

    describe('String operations', () => {
        test('should set and get values', () => {
            expect(storage.set('key1', 'value1')).toBe('OK');
            expect(storage.get('key1')).toBe('value1');
        });

        test('should return null for non-existent keys', () => {
            expect(storage.get('nonexistent')).toBeNull();
        });

        test('should delete keys', () => {
            storage.set('key1', 'value1');
            expect(storage.delete('key1')).toBe(1);
            expect(storage.get('key1')).toBeNull();
            expect(storage.delete('key1')).toBe(0);
        });

        test('should handle TTL', (done) => {
            storage.set('temp', 'value', 1); // 1 second TTL
            expect(storage.get('temp')).toBe('value');
            expect(storage.ttl('temp')).toBe(1);
            
            setTimeout(() => {
                expect(storage.get('temp')).toBeNull();
                done();
            }, 1100);
        });

        test('should increment and decrement', () => {
            expect(storage.incr('counter')).toBe(1);
            expect(storage.incr('counter')).toBe(2);
            expect(storage.decr('counter')).toBe(1);
            expect(storage.incrby('counter', 5)).toBe(6);
        });
    });

    describe('Hash operations', () => {
        test('should set and get hash fields', () => {
            expect(storage.hset('hash1', 'field1', 'value1')).toBe(1);
            expect(storage.hget('hash1', 'field1')).toBe('value1');
            expect(storage.hset('hash1', 'field1', 'value2')).toBe(0); // Update
        });

        test('should get all hash fields', () => {
            storage.hset('hash1', 'field1', 'value1');
            storage.hset('hash1', 'field2', 'value2');
            
            const result = storage.hgetall('hash1');
            expect(result).toEqual({ field1: 'value1', field2: 'value2' });
        });

        test('should delete hash fields', () => {
            storage.hset('hash1', 'field1', 'value1');
            expect(storage.hdel('hash1', 'field1')).toBe(1);
            expect(storage.hget('hash1', 'field1')).toBeNull();
        });
    });

    describe('List operations', () => {
        test('should push and pop from lists', () => {
            expect(storage.lpush('list1', 'a', 'b', 'c')).toBe(3);
            expect(storage.rpush('list1', 'd')).toBe(4);
            
            expect(storage.lpop('list1')).toBe('c');
            expect(storage.rpop('list1')).toBe('d');
            
            expect(storage.lrange('list1', 0, -1)).toEqual(['b', 'a']);
        });
    });

    describe('Set operations', () => {
        test('should add and remove set members', () => {
            expect(storage.sadd('set1', 'a', 'b', 'c')).toBe(3);
            expect(storage.sadd('set1', 'a')).toBe(0); // Already exists
            
            expect(storage.sismember('set1', 'a')).toBe(1);
            expect(storage.sismember('set1', 'd')).toBe(0);
            
            expect(storage.srem('set1', 'a')).toBe(1);
            expect(storage.smembers('set1')).toEqual(expect.arrayContaining(['b', 'c']));
        });
    });

    describe('Sorted set operations', () => {
        test('should add and retrieve sorted set members', () => {
            expect(storage.zadd('zset1', 1, 'a')).toBe(1);
            expect(storage.zadd('zset1', 3, 'c')).toBe(1);
            expect(storage.zadd('zset1', 2, 'b')).toBe(1);
            
            expect(storage.zrange('zset1', 0, -1)).toEqual(['a', 'b', 'c']);
            expect(storage.zrange('zset1', 0, -1, true)).toEqual(['a', 1, 'b', 2, 'c', 3]);
            expect(storage.zscore('zset1', 'b')).toBe('2');
        });
    });

    describe('Utility operations', () => {
        test('should check existence', () => {
            storage.set('key1', 'value1');
            expect(storage.exists('key1')).toBe(true);
            expect(storage.exists('nonexistent')).toBe(false);
        });

        test('should return keys matching pattern', () => {
            storage.set('user:1', 'data1');
            storage.set('user:2', 'data2');
            storage.set('session:1', 'session1');
            
            expect(storage.keys('user:*')).toEqual(expect.arrayContaining(['user:1', 'user:2']));
            expect(storage.keys('*')).toHaveLength(3);
        });

        test('should serialize and deserialize', () => {
            storage.set('string1', 'value1');
            storage.hset('hash1', 'field1', 'value1');
            storage.lpush('list1', 'item1');
            storage.sadd('set1', 'member1');
            storage.zadd('zset1', 1, 'member1');
            
            const serialized = storage.serialize();
            const newStorage = new RedisStorage();
            newStorage.deserialize(serialized);
            
            expect(newStorage.get('string1')).toBe('value1');
            expect(newStorage.hget('hash1', 'field1')).toBe('value1');
            expect(newStorage.lrange('list1', 0, -1)).toEqual(['item1']);
            expect(newStorage.smembers('set1')).toEqual(['member1']);
            expect(newStorage.zscore('zset1', 'member1')).toBe('1');
        });
    });
});
