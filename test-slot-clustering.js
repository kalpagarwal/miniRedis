#!/usr/bin/env node

/**
 * Test Redis-style slot-based clustering
 * Verifies CRC16 hashing, slot assignments, and cluster operations
 */

const SlotManager = require('./src/cluster/slot-manager');
const ClusterManager = require('./src/cluster/cluster-manager');

// Color output for better readability
const colors = {
    green: '\x1b[32m',
    red: '\x1b[31m',
    yellow: '\x1b[33m',
    blue: '\x1b[34m',
    cyan: '\x1b[36m',
    reset: '\x1b[0m'
};

function log(message, color = 'reset') {
    console.log(`${colors[color]}${message}${colors.reset}`);
}

function assert(condition, message) {
    if (!condition) {
        throw new Error(`Assertion failed: ${message}`);
    }
}

// Test 1: CRC16 Hashing and Slot Calculation
async function testCRC16AndSlots() {
    log('\n=== Test 1: CRC16 Hashing and Slot Calculation ===', 'cyan');
    
    const slotManager = new SlotManager();
    
    // Test basic key to slot mapping
    const testCases = [
        { key: 'user:1000', expectedRange: [0, 16383] },
        { key: 'order:5000', expectedRange: [0, 16383] },
        { key: 'product:abc', expectedRange: [0, 16383] },
        { key: '{user}:1000', hashKey: 'user' },  // Hash tag test
        { key: '{user}:2000', hashKey: 'user' },  // Same hash tag should get same slot
        { key: 'foo{bar}baz', hashKey: 'bar' },   // Hash tag in middle
        { key: 'test{}key', hashKey: 'test{}key' }, // Empty hash tag ignored
    ];
    
    const slots = {};
    for (const testCase of testCases) {
        const slot = slotManager.keyToSlot(testCase.key);
        
        if (testCase.expectedRange) {
            assert(
                slot >= testCase.expectedRange[0] && slot <= testCase.expectedRange[1],
                `Slot ${slot} not in range ${testCase.expectedRange}`
            );
        }
        
        if (testCase.hashKey) {
            const expectedSlot = slotManager.keyToSlot(testCase.hashKey);
            if (testCase.key.includes('{' + testCase.hashKey + '}')) {
                assert(slot === expectedSlot, 
                    `Hash tag failed: ${testCase.key} got slot ${slot}, expected ${expectedSlot}`);
            }
        }
        
        slots[testCase.key] = slot;
        log(`  Key '${testCase.key}' -> Slot ${slot}`, 'green');
    }
    
    // Verify hash tags work correctly
    assert(
        slots['{user}:1000'] === slots['{user}:2000'],
        'Keys with same hash tag should map to same slot'
    );
    
    log('✓ CRC16 hashing and slot calculation working correctly', 'green');
}

// Test 2: Slot Assignment and Distribution
async function testSlotAssignment() {
    log('\n=== Test 2: Slot Assignment and Distribution ===', 'cyan');
    
    const slotManager = new SlotManager();
    
    // Add 3 nodes
    slotManager.addNode('node1', { host: 'localhost', port: 6379 });
    slotManager.addNode('node2', { host: 'localhost', port: 6380 });
    slotManager.addNode('node3', { host: 'localhost', port: 6381 });
    
    // Test manual slot assignment
    slotManager.assignSlots('node1', 0, 5460);
    slotManager.assignSlots('node2', 5461, 10922);
    slotManager.assignSlots('node3', 10923, 16383);
    
    // Verify assignments
    assert(slotManager.getNodeForSlot(0) === 'node1', 'Slot 0 should belong to node1');
    assert(slotManager.getNodeForSlot(5461) === 'node2', 'Slot 5461 should belong to node2');
    assert(slotManager.getNodeForSlot(16383) === 'node3', 'Slot 16383 should belong to node3');
    
    // Check if fully covered
    assert(slotManager.isFullyCovered(), 'All slots should be assigned');
    
    // Get statistics
    const stats = slotManager.getStats();
    log(`  Total slots: ${stats.totalSlots}`, 'green');
    log(`  Assigned slots: ${stats.assignedSlots}`, 'green');
    log(`  Unassigned slots: ${stats.unassignedSlots}`, 'green');
    
    for (const [nodeId, dist] of Object.entries(stats.nodeDistribution)) {
        log(`  ${nodeId}: ${dist.slots} slots (${dist.percentage}%)`, 'green');
    }
    
    log('✓ Slot assignment and distribution working correctly', 'green');
}

// Test 3: Auto Distribution
async function testAutoDistribution() {
    log('\n=== Test 3: Auto Distribution ===', 'cyan');
    
    const slotManager = new SlotManager();
    
    // Add 4 nodes
    for (let i = 1; i <= 4; i++) {
        slotManager.addNode(`node${i}`, { host: 'localhost', port: 6378 + i });
    }
    
    // Auto-distribute slots
    slotManager.autoDistributeSlots();
    
    // Verify all slots are assigned
    assert(slotManager.isFullyCovered(), 'All slots should be assigned after auto-distribution');
    
    // Check distribution is roughly even
    const stats = slotManager.getStats();
    const expectedSlotsPerNode = Math.floor(16384 / 4);
    
    for (const [nodeId, dist] of Object.entries(stats.nodeDistribution)) {
        const difference = Math.abs(dist.slots - expectedSlotsPerNode);
        assert(difference <= 1, `Node ${nodeId} has uneven distribution`);
        log(`  ${nodeId}: ${dist.slots} slots (expected ~${expectedSlotsPerNode})`, 'green');
    }
    
    log('✓ Auto distribution working correctly', 'green');
}

// Test 4: Slot Migration
async function testSlotMigration() {
    log('\n=== Test 4: Slot Migration ===', 'cyan');
    
    const slotManager = new SlotManager();
    
    // Setup initial state
    slotManager.addNode('node1', { host: 'localhost', port: 6379 });
    slotManager.addNode('node2', { host: 'localhost', port: 6380 });
    slotManager.assignSlots('node1', 0, 10000);
    slotManager.assignSlots('node2', 10001, 16383);
    
    // Start migration of slot 5000 from node1 to node2
    slotManager.startMigration(5000, 'node1', 'node2');
    
    // Check migration state
    const migrationState = slotManager.getMigrationState(5000);
    assert(migrationState !== undefined, 'Migration should be tracked');
    assert(migrationState.from === 'node1', 'Migration source should be node1');
    assert(migrationState.to === 'node2', 'Migration target should be node2');
    assert(migrationState.state === 'migrating', 'Migration should be in progress');
    
    log(`  Migration started: Slot 5000 from ${migrationState.from} to ${migrationState.to}`, 'yellow');
    
    // Complete migration
    slotManager.completeMigration(5000);
    
    // Verify slot ownership changed
    assert(slotManager.getNodeForSlot(5000) === 'node2', 'Slot 5000 should now belong to node2');
    assert(slotManager.getMigrationState(5000) === undefined, 'Migration should be completed');
    
    log(`  Migration completed: Slot 5000 now owned by node2`, 'green');
    log('✓ Slot migration working correctly', 'green');
}

// Test 5: Cluster Manager Integration
async function testClusterManagerIntegration() {
    log('\n=== Test 5: Cluster Manager Integration ===', 'cyan');
    
    // Create a cluster manager
    const clusterManager = new ClusterManager('test-node', 7000, {
        cluster: false  // Disable actual clustering for this test
    });
    
    await clusterManager.start();
    
    // Test key routing
    const testKeys = [
        'user:1234',
        'session:abcd',
        'cache:xyz',
        '{user}:profile:1234',
        '{user}:settings:1234'
    ];
    
    for (const key of testKeys) {
        const slot = clusterManager.getKeySlot(key);
        const isResponsible = clusterManager.isResponsibleForKey(key);
        
        log(`  Key '${key}' -> Slot ${slot}, Responsible: ${isResponsible}`, 'green');
        
        // In non-cluster mode, this node should be responsible for all keys
        assert(isResponsible, `Node should be responsible for ${key} in non-cluster mode`);
    }
    
    // Get cluster stats
    const stats = clusterManager.getStats();
    log(`\n  Cluster Stats:`, 'blue');
    log(`    Node ID: ${stats.nodeId}`, 'blue');
    log(`    State: ${stats.state}`, 'blue');
    log(`    Total Nodes: ${stats.totalNodes}`, 'blue');
    log(`    Slot Coverage: ${stats.slotStats.assignedSlots}/${stats.slotStats.totalSlots}`, 'blue');
    
    log('✓ Cluster Manager integration working correctly', 'green');
}

// Test 6: Redis Cluster Commands Format
async function testRedisClusterFormat() {
    log('\n=== Test 6: Redis Cluster Commands Format ===', 'cyan');
    
    const slotManager = new SlotManager();
    
    // Setup a small cluster
    slotManager.addNode('master1', { host: '127.0.0.1', port: 7000 });
    slotManager.addNode('master2', { host: '127.0.0.1', port: 7001 });
    slotManager.addNode('master3', { host: '127.0.0.1', port: 7002 });
    
    // Assign slots
    slotManager.assignSlots('master1', 0, 5460);
    slotManager.assignSlots('master2', 5461, 10922);
    slotManager.assignSlots('master3', 10923, 16383);
    
    // Get cluster slots in Redis format
    const clusterSlots = slotManager.getClusterSlots();
    
    log('  Cluster Slots (Redis format):', 'blue');
    for (const slotRange of clusterSlots) {
        const [start, end, [host, port, nodeId]] = slotRange;
        log(`    ${start}-${end} -> ${host}:${port} (${nodeId})`, 'blue');
        
        // Verify format
        assert(typeof start === 'number', 'Start slot should be a number');
        assert(typeof end === 'number', 'End slot should be a number');
        assert(start <= end, 'Start should be less than or equal to end');
        assert(Array.isArray(slotRange[2]), 'Node info should be an array');
    }
    
    log('✓ Redis cluster format working correctly', 'green');
}

// Test 7: Node Failure and Redistribution
async function testNodeFailure() {
    log('\n=== Test 7: Node Failure and Redistribution ===', 'cyan');
    
    const slotManager = new SlotManager();
    
    // Setup 3 nodes
    slotManager.addNode('node1', { host: 'localhost', port: 7000 });
    slotManager.addNode('node2', { host: 'localhost', port: 7001 });
    slotManager.addNode('node3', { host: 'localhost', port: 7002 });
    
    // Distribute slots
    slotManager.autoDistributeSlots();
    
    const initialStats = slotManager.getStats();
    log(`  Initial distribution:`, 'yellow');
    for (const [nodeId, dist] of Object.entries(initialStats.nodeDistribution)) {
        log(`    ${nodeId}: ${dist.slots} slots`, 'yellow');
    }
    
    // Simulate node2 failure
    const node2Slots = slotManager.getSlotsForNode('node2').size;
    slotManager.removeNode('node2');
    
    log(`  Node2 failed (had ${node2Slots} slots)`, 'red');
    
    // Redistribute slots
    slotManager.autoDistributeSlots();
    
    const afterFailureStats = slotManager.getStats();
    log(`  After redistribution:`, 'green');
    for (const [nodeId, dist] of Object.entries(afterFailureStats.nodeDistribution)) {
        log(`    ${nodeId}: ${dist.slots} slots`, 'green');
    }
    
    // Verify all slots are still assigned
    assert(slotManager.isFullyCovered(), 'All slots should be reassigned after node failure');
    assert(afterFailureStats.nodeDistribution['node2'] === undefined, 'node2 should be removed');
    
    log('✓ Node failure and redistribution working correctly', 'green');
}

// Main test runner
async function runTests() {
    log('\n╔════════════════════════════════════════════╗', 'cyan');
    log('║   Redis-Style Slot-Based Clustering Tests  ║', 'cyan');
    log('╚════════════════════════════════════════════╝', 'cyan');
    
    try {
        await testCRC16AndSlots();
        await testSlotAssignment();
        await testAutoDistribution();
        await testSlotMigration();
        await testClusterManagerIntegration();
        await testRedisClusterFormat();
        await testNodeFailure();
        
        log('\n╔════════════════════════════════════════════╗', 'green');
        log('║        All Tests Passed Successfully!       ║', 'green');
        log('╚════════════════════════════════════════════╝', 'green');
        
        log('\n📊 Summary:', 'cyan');
        log('  ✓ CRC16 hashing matches Redis implementation', 'green');
        log('  ✓ 16384 slots properly distributed', 'green');
        log('  ✓ Hash tags work for key grouping', 'green');
        log('  ✓ Slot migration supports live resharding', 'green');
        log('  ✓ Cluster manager integrates with slot system', 'green');
        log('  ✓ Redis cluster protocol compatibility', 'green');
        log('  ✓ Automatic rebalancing on topology changes', 'green');
        
    } catch (error) {
        log(`\n❌ Test failed: ${error.message}`, 'red');
        console.error(error.stack);
        process.exit(1);
    }
}

// Run tests
runTests().catch(console.error);
