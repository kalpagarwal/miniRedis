#!/usr/bin/env node

const MiniRedisServer = require('./src/server');
const MiniRedisClient = require('./src/client/redis-client');

async function testBasicFunctionality() {
    console.log('🚀 Starting MiniRedis test...\n');

    // Start server
    const server = new MiniRedisServer({
        port: 6380, // Use different port to avoid conflicts
        cluster: false, // Start in single-node mode for testing
        persistence: false // Disable persistence for quick testing
    });

    try {
        await server.start();
        console.log('✅ Server started successfully\n');

        // Wait a moment for server to be ready
        await sleep(1000);

        // Connect client
        const client = new MiniRedisClient({ port: 6380 });
        await client.connect();
        console.log('✅ Client connected successfully\n');

        // Test basic operations
        console.log('🧪 Testing basic operations...');
        
        // String operations
        await client.set('name', 'MiniRedis');
        const name = await client.get('name');
        console.log(`SET/GET: ${name}`);
        
        // Counter operations
        await client.incr('counter');
        await client.incr('counter');
        const counter = await client.get('counter');
        console.log(`INCR: ${counter}`);
        
        // Hash operations
        await client.hset('user:1', 'name', 'Alice');
        await client.hset('user:1', 'age', '25');
        const user = await client.hgetall('user:1');
        console.log(`HASH: ${JSON.stringify(user)}`);
        
        // List operations
        await client.lpush('tasks', 'task1', 'task2');
        const tasks = await client.lrange('tasks', 0, -1);
        console.log(`LIST: ${JSON.stringify(tasks)}`);
        
        // Set operations
        await client.sadd('tags', 'redis', 'database', 'nosql');
        const tags = await client.smembers('tags');
        console.log(`SET: ${JSON.stringify(tags)}`);
        
        // Sorted set operations
        await client.zadd('scores', 100, 'player1');
        await client.zadd('scores', 85, 'player2');
        const topScores = await client.zrange('scores', 0, -1, true);
        console.log(`ZSET: ${JSON.stringify(topScores)}`);
        
        // Server info
        const info = await client.info();
        console.log(`\\nServer keys: ${info.keyspace.keys}`);
        console.log(`Memory usage: ${Math.round(info.memory.used / 1024)}KB`);

        console.log('\\n✅ All basic tests passed!');

        // Cleanup
        await client.disconnect();
        await server.shutdown();
        
        console.log('✅ Test completed successfully');

    } catch (error) {
        console.error('❌ Test failed:', error.message);
        await server.shutdown();
        process.exit(1);
    }
}

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

// Run the test
if (require.main === module) {
    testBasicFunctionality().catch(error => {
        console.error('❌ Test error:', error);
        process.exit(1);
    });
}
