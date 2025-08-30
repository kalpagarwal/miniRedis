const MiniRedisClient = require('../src/client/redis-client');

/**
 * Example: Using MiniRedis client
 */

async function demonstrateFeatures() {
    const client = new MiniRedisClient({ host: 'localhost', port: 6379 });

    try {
        await client.connect();
        console.log('Connected to MiniRedis!\\n');

        // === Basic String Operations ===
        console.log('=== String Operations ===');
        
        await client.set('name', 'MiniRedis');
        console.log('SET name MiniRedis');
        
        const name = await client.get('name');
        console.log('GET name =>', name);
        
        await client.set('counter', '10');
        const incrResult = await client.incr('counter');
        console.log('INCR counter =>', incrResult);
        
        // Set with expiration
        await client.set('session', 'abc123', { ex: 60 });
        const ttl = await client.ttl('session');
        console.log('TTL session =>', ttl, 'seconds\\n');

        // === Hash Operations ===
        console.log('=== Hash Operations ===');
        
        await client.hset('user:1', 'name', 'John Doe');
        await client.hset('user:1', 'email', 'john@example.com');
        await client.hset('user:1', 'age', '30');
        
        const userName = await client.hget('user:1', 'name');
        console.log('HGET user:1 name =>', userName);
        
        const userInfo = await client.hgetall('user:1');
        console.log('HGETALL user:1 =>', userInfo);
        console.log();

        // === List Operations ===
        console.log('=== List Operations ===');
        
        await client.lpush('tasks', 'task1', 'task2', 'task3');
        console.log('LPUSH tasks task1 task2 task3');
        
        const taskList = await client.lrange('tasks', 0, -1);
        console.log('LRANGE tasks 0 -1 =>', taskList);
        
        const poppedTask = await client.rpop('tasks');
        console.log('RPOP tasks =>', poppedTask);
        console.log();

        // === Set Operations ===
        console.log('=== Set Operations ===');
        
        await client.sadd('tags', 'redis', 'database', 'nosql', 'cluster');
        console.log('SADD tags redis database nosql cluster');
        
        const tags = await client.smembers('tags');
        console.log('SMEMBERS tags =>', tags);
        
        const isNoSQL = await client.sismember('tags', 'nosql');
        console.log('SISMEMBER tags nosql =>', isNoSQL);
        console.log();

        // === Sorted Set Operations ===
        console.log('=== Sorted Set Operations ===');
        
        await client.zadd('leaderboard', 100, 'player1');
        await client.zadd('leaderboard', 85, 'player2');
        await client.zadd('leaderboard', 92, 'player3');
        
        const topPlayers = await client.zrange('leaderboard', 0, -1, true);
        console.log('ZRANGE leaderboard 0 -1 WITHSCORES =>', topPlayers);
        
        const player1Score = await client.zscore('leaderboard', 'player1');
        console.log('ZSCORE leaderboard player1 =>', player1Score);
        console.log();

        // === Pipeline Operations ===
        console.log('=== Pipeline Operations ===');
        
        const pipelineCommands = [
            ['SET', 'key1', 'value1'],
            ['SET', 'key2', 'value2'],
            ['GET', 'key1'],
            ['GET', 'key2'],
            ['DEL', 'key1', 'key2']
        ];
        
        const pipelineResults = await client.pipeline(pipelineCommands);
        console.log('Pipeline results =>', pipelineResults);
        console.log();

        // === Server Information ===
        console.log('=== Server Information ===');
        
        const info = await client.info();
        console.log('Server info =>', JSON.stringify(info, null, 2));
        
        const dbsize = await client.dbsize();
        console.log('DBSIZE =>', dbsize);
        
        const allKeys = await client.keys('*');
        console.log('KEYS * =>', allKeys);
        console.log();

        // === Cluster Commands (if cluster mode) ===
        try {
            console.log('=== Cluster Information ===');
            
            const clusterInfo = await client.clusterInfo();
            console.log('CLUSTER INFO =>', clusterInfo);
            
            const clusterNodes = await client.clusterNodes();
            console.log('CLUSTER NODES =>', clusterNodes);
            
        } catch (error) {
            console.log('Cluster commands not available (single node mode)');
        }

    } catch (error) {
        console.error('Error:', error.message);
    } finally {
        await client.disconnect();
    }
}

// PubSub example
async function demonstratePubSub() {
    console.log('\\n=== PubSub Demonstration ===');
    
    const publisher = new MiniRedisClient({ host: 'localhost', port: 6379 });
    const subscriber = new MiniRedisClient({ host: 'localhost', port: 6379 });

    try {
        await publisher.connect();
        await subscriber.connect();

        // Subscribe to channel
        await subscriber.subscribe('news', (channel, message) => {
            console.log(`Received on ${channel}: ${message}`);
        });

        console.log('Subscribed to news channel');

        // Publish messages
        setTimeout(async () => {
            await publisher.publish('news', 'Breaking: MiniRedis cluster is running!');
            await publisher.publish('news', 'Update: All nodes are healthy');
            await publisher.publish('news', 'Info: Replication is working');
        }, 1000);

        // Keep subscription alive for a while
        setTimeout(async () => {
            await subscriber.unsubscribe('news');
            await publisher.disconnect();
            await subscriber.disconnect();
        }, 5000);

    } catch (error) {
        console.error('PubSub error:', error);
    }
}

// Load testing example
async function loadTest() {
    console.log('\\n=== Load Test ===');
    
    const client = new MiniRedisClient({ host: 'localhost', port: 6379 });
    
    try {
        await client.connect();
        
        const startTime = Date.now();
        const operations = 1000;
        
        console.log(`Running ${operations} operations...`);
        
        const promises = [];
        for (let i = 0; i < operations; i++) {
            promises.push(client.set(`test:${i}`, `value${i}`));
        }
        
        await Promise.all(promises);
        
        const duration = Date.now() - startTime;
        const opsPerSec = Math.round(operations / (duration / 1000));
        
        console.log(`Completed ${operations} SET operations in ${duration}ms`);
        console.log(`Operations per second: ${opsPerSec}`);
        
        // Test reads
        const readStartTime = Date.now();
        const readPromises = [];
        
        for (let i = 0; i < operations; i++) {
            readPromises.push(client.get(`test:${i}`));
        }
        
        await Promise.all(readPromises);
        
        const readDuration = Date.now() - readStartTime;
        const readsPerSec = Math.round(operations / (readDuration / 1000));
        
        console.log(`Completed ${operations} GET operations in ${readDuration}ms`);
        console.log(`Reads per second: ${readsPerSec}`);
        
        // Cleanup
        const keys = await client.keys('test:*');
        if (keys.length > 0) {
            await client.del(...keys);
            console.log(`Cleaned up ${keys.length} test keys`);
        }
        
    } catch (error) {
        console.error('Load test error:', error);
    } finally {
        await client.disconnect();
    }
}

// Data structure examples
async function demonstrateDataStructures() {
    console.log('\\n=== Advanced Data Structures ===');
    
    const client = new MiniRedisClient({ host: 'localhost', port: 6379 });
    
    try {
        await client.connect();
        
        // Shopping cart example using hash
        console.log('Shopping Cart (Hash):');
        await client.hset('cart:user123', 'item1', '2');
        await client.hset('cart:user123', 'item2', '1');
        await client.hset('cart:user123', 'item3', '5');
        
        const cart = await client.hgetall('cart:user123');
        console.log('Cart contents:', cart);
        
        // Activity feed using list
        console.log('\\nActivity Feed (List):');
        await client.lpush('feed:user123', 'User logged in');
        await client.lpush('feed:user123', 'User added item to cart');
        await client.lpush('feed:user123', 'User made purchase');
        
        const recentActivity = await client.lrange('feed:user123', 0, 4);
        console.log('Recent activity:', recentActivity);
        
        // Friends list using set
        console.log('\\nFriends (Set):');
        await client.sadd('friends:user123', 'alice', 'bob', 'charlie');
        await client.sadd('friends:alice', 'user123', 'david', 'eve');
        
        const friends = await client.smembers('friends:user123');
        console.log('User123 friends:', friends);
        
        // Game leaderboard using sorted set
        console.log('\\nGame Leaderboard (Sorted Set):');
        await client.zadd('game:scores', 1500, 'alice');
        await client.zadd('game:scores', 1200, 'bob');
        await client.zadd('game:scores', 1800, 'charlie');
        await client.zadd('game:scores', 1350, 'david');
        
        const topScores = await client.zrange('game:scores', 0, 2, true);
        console.log('Top 3 scores:', topScores);
        
    } catch (error) {
        console.error('Data structures demo error:', error);
    } finally {
        await client.disconnect();
    }
}

// Main execution
async function main() {
    console.log('MiniRedis Client Examples\\n');
    
    await demonstrateFeatures();
    await demonstratePubSub();
    await loadTest();
    await demonstrateDataStructures();
    
    console.log('\\nAll examples completed!');
}

if (require.main === module) {
    main().catch(error => {
        console.error('Example error:', error);
        process.exit(1);
    });
}
