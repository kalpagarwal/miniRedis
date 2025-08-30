const MiniRedisServer = require('../src/server');

/**
 * Example: Setting up a MiniRedis cluster
 */

async function createCluster() {
    console.log('Setting up MiniRedis cluster...');

    // Node 1 - First node (seed node)
    const node1 = new MiniRedisServer({
        port: 7001,
        nodeId: 'node-1',
        cluster: true,
        seedNodes: [], // First node has no seeds
        dataDir: './data/node1'
    });

    // Node 2 - Joins cluster via node1
    const node2 = new MiniRedisServer({
        port: 7002,
        nodeId: 'node-2',
        cluster: true,
        seedNodes: [{ host: 'localhost', port: 7001, id: 'node-1' }],
        dataDir: './data/node2'
    });

    // Node 3 - Joins cluster via node1
    const node3 = new MiniRedisServer({
        port: 7003,
        nodeId: 'node-3',
        cluster: true,
        seedNodes: [{ host: 'localhost', port: 7001, id: 'node-1' }],
        dataDir: './data/node3'
    });

    try {
        // Start nodes sequentially
        console.log('Starting node 1...');
        await node1.start();
        
        await sleep(2000); // Give time for node1 to initialize
        
        console.log('Starting node 2...');
        await node2.start();
        
        await sleep(2000);
        
        console.log('Starting node 3...');
        await node3.start();
        
        await sleep(3000); // Allow cluster to stabilize

        console.log('\\n=== Cluster Setup Complete ===');
        console.log('Node 1: localhost:7001 (cluster: 17001)');
        console.log('Node 2: localhost:7002 (cluster: 17002)');
        console.log('Node 3: localhost:7003 (cluster: 17003)');
        
        // Show cluster status
        console.log('\\n=== Cluster Status ===');
        console.log('Node 1 stats:', node1.cluster.getStats());
        console.log('Node 2 stats:', node2.cluster.getStats());
        console.log('Node 3 stats:', node3.cluster.getStats());

        // Graceful shutdown handler
        process.on('SIGINT', async () => {
            console.log('\\nShutting down cluster...');
            await Promise.all([
                node1.shutdown(),
                node2.shutdown(),
                node3.shutdown()
            ]);
            process.exit(0);
        });

        console.log('\\nCluster is running. Press Ctrl+C to stop.');
        
        // Keep process alive
        setInterval(() => {
            // Log cluster health every 30 seconds
            console.log('\\n=== Cluster Health ===');
            console.log(`Node 1: ${node1.cluster.getHealthMetrics().healthyNodes}/${node1.cluster.getHealthMetrics().totalNodes} healthy`);
            console.log(`Node 2: ${node2.cluster.getHealthMetrics().healthyNodes}/${node2.cluster.getHealthMetrics().totalNodes} healthy`);
            console.log(`Node 3: ${node3.cluster.getHealthMetrics().healthyNodes}/${node3.cluster.getHealthMetrics().totalNodes} healthy`);
        }, 30000);

    } catch (error) {
        console.error('Failed to start cluster:', error);
        process.exit(1);
    }
}

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

// Run cluster setup
if (require.main === module) {
    createCluster().catch(error => {
        console.error('Cluster setup failed:', error);
        process.exit(1);
    });
}
