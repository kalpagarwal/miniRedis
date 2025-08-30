const fs = require('fs').promises;
const path = require('path');

/**
 * Monitoring and Metrics Collection
 */
class MonitoringManager {
    constructor(server, config = {}) {
        this.server = server;
        this.metricsInterval = config.metricsInterval || 60000; // 1 minute
        this.retentionPeriod = config.retentionPeriod || 24 * 60 * 60 * 1000; // 24 hours
        this.metricsFile = config.metricsFile || 'metrics.json';
        
        this.metrics = [];
        this.alerts = [];
        this.thresholds = {
            memoryUsage: config.memoryThreshold || 512 * 1024 * 1024, // 512MB
            commandsPerSecond: config.commandsThreshold || 1000,
            replicationLag: config.replicationLagThreshold || 5000, // 5 seconds
            connectionCount: config.connectionThreshold || 100
        };
        
        this.startMetricsCollection();
    }

    // Start collecting metrics
    startMetricsCollection() {
        setInterval(() => {
            this.collectMetrics();
        }, this.metricsInterval);
        
        console.log(`Metrics collection started (interval: ${this.metricsInterval}ms)`);
    }

    // Collect current metrics
    collectMetrics() {
        const timestamp = Date.now();
        const serverInfo = this.server.getServerInfo();
        const performance = this.server.getPerformanceMetrics();
        const health = this.server.getHealthStatus();
        
        const metric = {
            timestamp,
            server: {
                uptime: serverInfo.server.uptime,
                version: serverInfo.server.version,
                role: serverInfo.server.role
            },
            performance: {
                commandsPerSecond: performance.commandsPerSecond,
                memoryUsage: performance.memoryUsage.heapUsed,
                cpuUsage: performance.cpuUsage,
                activeConnections: performance.networkStats.activeConnections
            },
            cluster: serverInfo.cluster ? {
                totalNodes: serverInfo.cluster.totalNodes,
                healthyNodes: serverInfo.cluster.activeNodes,
                state: serverInfo.cluster.state
            } : null,
            replication: serverInfo.replication ? {
                role: serverInfo.replication.role,
                slaves: serverInfo.replication.slaves.length,
                replicationLag: serverInfo.replication.stats.replicationLag
            } : null,
            storage: {
                keys: serverInfo.keyspace.keys,
                expires: serverInfo.keyspace.expires
            },
            health: health.status
        };
        
        this.metrics.push(metric);
        
        // Clean old metrics
        this.cleanOldMetrics();
        
        // Check alerts
        this.checkAlerts(metric);
        
        // Save metrics periodically
        if (this.metrics.length % 10 === 0) {
            this.saveMetrics();
        }
    }

    // Clean old metrics
    cleanOldMetrics() {
        const cutoff = Date.now() - this.retentionPeriod;
        this.metrics = this.metrics.filter(metric => metric.timestamp > cutoff);
    }

    // Check for alert conditions
    checkAlerts(metric) {
        const alerts = [];
        
        // Memory usage alert
        if (metric.performance.memoryUsage > this.thresholds.memoryUsage) {
            alerts.push({
                type: 'HIGH_MEMORY_USAGE',
                severity: 'warning',
                message: `Memory usage ${Math.round(metric.performance.memoryUsage / 1024 / 1024)}MB exceeds threshold`,
                timestamp: metric.timestamp,
                value: metric.performance.memoryUsage
            });
        }
        
        // Commands per second alert
        if (metric.performance.commandsPerSecond > this.thresholds.commandsPerSecond) {
            alerts.push({
                type: 'HIGH_COMMAND_RATE',
                severity: 'info',
                message: `High command rate: ${metric.performance.commandsPerSecond} ops/sec`,
                timestamp: metric.timestamp,
                value: metric.performance.commandsPerSecond
            });
        }
        
        // Replication lag alert
        if (metric.replication && metric.replication.replicationLag > this.thresholds.replicationLag) {
            alerts.push({
                type: 'HIGH_REPLICATION_LAG',
                severity: 'warning',
                message: `Replication lag ${metric.replication.replicationLag}ms exceeds threshold`,
                timestamp: metric.timestamp,
                value: metric.replication.replicationLag
            });
        }
        
        // Connection count alert
        if (metric.performance.activeConnections > this.thresholds.connectionCount) {
            alerts.push({
                type: 'HIGH_CONNECTION_COUNT',
                severity: 'warning',
                message: `Active connections ${metric.performance.activeConnections} exceeds threshold`,
                timestamp: metric.timestamp,
                value: metric.performance.activeConnections
            });
        }
        
        // Cluster health alert
        if (metric.cluster && metric.cluster.healthyNodes < metric.cluster.totalNodes) {
            alerts.push({
                type: 'CLUSTER_UNHEALTHY',
                severity: 'critical',
                message: `Only ${metric.cluster.healthyNodes}/${metric.cluster.totalNodes} nodes healthy`,
                timestamp: metric.timestamp,
                value: metric.cluster.healthyNodes / metric.cluster.totalNodes
            });
        }
        
        // Add new alerts
        for (const alert of alerts) {
            this.addAlert(alert);
        }
    }

    // Add an alert
    addAlert(alert) {
        // Check if similar alert already exists recently
        const recentSimilar = this.alerts.find(existing => 
            existing.type === alert.type && 
            (alert.timestamp - existing.timestamp) < 300000 // 5 minutes
        );
        
        if (!recentSimilar) {
            this.alerts.push(alert);
            console.warn(`ALERT [${alert.severity.toUpperCase()}]: ${alert.message}`);
            
            // Keep only recent alerts
            const cutoff = Date.now() - (24 * 60 * 60 * 1000); // 24 hours
            this.alerts = this.alerts.filter(a => a.timestamp > cutoff);
        }
    }

    // Get current metrics
    getCurrentMetrics() {
        return this.metrics.length > 0 ? this.metrics[this.metrics.length - 1] : null;
    }

    // Get metrics for time range
    getMetricsRange(startTime, endTime) {
        return this.metrics.filter(metric => 
            metric.timestamp >= startTime && metric.timestamp <= endTime
        );
    }

    // Get average metrics over time period
    getAverageMetrics(minutes = 60) {
        const cutoff = Date.now() - (minutes * 60 * 1000);
        const recentMetrics = this.metrics.filter(m => m.timestamp > cutoff);
        
        if (recentMetrics.length === 0) return null;
        
        const sum = recentMetrics.reduce((acc, metric) => {
            acc.commandsPerSecond += metric.performance.commandsPerSecond;
            acc.memoryUsage += metric.performance.memoryUsage;
            acc.activeConnections += metric.performance.activeConnections;
            acc.keys += metric.storage.keys;
            return acc;
        }, { commandsPerSecond: 0, memoryUsage: 0, activeConnections: 0, keys: 0 });
        
        const count = recentMetrics.length;
        return {
            commandsPerSecond: Math.round(sum.commandsPerSecond / count),
            memoryUsage: Math.round(sum.memoryUsage / count),
            activeConnections: Math.round(sum.activeConnections / count),
            keys: Math.round(sum.keys / count),
            period: `${minutes} minutes`,
            samples: count
        };
    }

    // Get alerts
    getAlerts(severity = null) {
        if (severity) {
            return this.alerts.filter(alert => alert.severity === severity);
        }
        return [...this.alerts];
    }

    // Clear alerts
    clearAlerts() {
        this.alerts = [];
    }

    // Save metrics to file
    async saveMetrics() {
        try {
            const data = {
                timestamp: Date.now(),
                metrics: this.metrics.slice(-100), // Keep last 100 metrics
                alerts: this.alerts.slice(-50) // Keep last 50 alerts
            };
            
            await fs.writeFile(this.metricsFile, JSON.stringify(data, null, 2));
        } catch (error) {
            console.error('Failed to save metrics:', error);
        }
    }

    // Load metrics from file
    async loadMetrics() {
        try {
            const data = await fs.readFile(this.metricsFile, 'utf8');
            const parsed = JSON.parse(data);
            
            this.metrics = parsed.metrics || [];
            this.alerts = parsed.alerts || [];
            
            console.log(`Loaded ${this.metrics.length} metrics and ${this.alerts.length} alerts`);
        } catch (error) {
            if (error.code !== 'ENOENT') {
                console.error('Failed to load metrics:', error);
            }
        }
    }

    // Generate performance report
    generateReport(hours = 24) {
        const cutoff = Date.now() - (hours * 60 * 60 * 1000);
        const periodMetrics = this.metrics.filter(m => m.timestamp > cutoff);
        
        if (periodMetrics.length === 0) {
            return { error: 'No metrics available for the specified period' };
        }
        
        const report = {
            period: `${hours} hours`,
            summary: {
                totalSamples: periodMetrics.length,
                startTime: new Date(periodMetrics[0].timestamp).toISOString(),
                endTime: new Date(periodMetrics[periodMetrics.length - 1].timestamp).toISOString()
            },
            performance: this.analyzePerformance(periodMetrics),
            availability: this.analyzeAvailability(periodMetrics),
            alerts: this.alerts.filter(a => a.timestamp > cutoff),
            recommendations: this.generateRecommendations(periodMetrics)
        };\
        \n        return report;\n    }\n\n    // Analyze performance metrics\n    analyzePerformance(metrics) {\n        const commandRates = metrics.map(m => m.performance.commandsPerSecond);\n        const memoryUsages = metrics.map(m => m.performance.memoryUsage);\n        const connections = metrics.map(m => m.performance.activeConnections);\n        \n        return {\n            commandsPerSecond: {\n                min: Math.min(...commandRates),\n                max: Math.max(...commandRates),\n                avg: Math.round(commandRates.reduce((a, b) => a + b, 0) / commandRates.length),\n                p95: this.percentile(commandRates, 0.95)\n            },\n            memoryUsage: {\n                min: Math.min(...memoryUsages),\n                max: Math.max(...memoryUsages),\n                avg: Math.round(memoryUsages.reduce((a, b) => a + b, 0) / memoryUsages.length),\n                p95: this.percentile(memoryUsages, 0.95)\n            },\n            connections: {\n                min: Math.min(...connections),\n                max: Math.max(...connections),\n                avg: Math.round(connections.reduce((a, b) => a + b, 0) / connections.length)\n            }\n        };\n    }\n\n    // Analyze availability\n    analyzeAvailability(metrics) {\n        const healthyCount = metrics.filter(m => m.health === 'healthy').length;\n        const availability = (healthyCount / metrics.length) * 100;\n        \n        return {\n            availability: availability.toFixed(2) + '%',\n            totalSamples: metrics.length,\n            healthySamples: healthyCount,\n            downtime: metrics.length - healthyCount\n        };\n    }\n\n    // Generate recommendations\n    generateRecommendations(metrics) {\n        const recommendations = [];\n        const latest = metrics[metrics.length - 1];\n        \n        // Memory recommendations\n        if (latest.performance.memoryUsage > this.thresholds.memoryUsage * 0.8) {\n            recommendations.push({\n                type: 'MEMORY',\n                message: 'Consider increasing memory or implementing memory optimization',\n                priority: 'medium'\n            });\n        }\n        \n        // Cluster recommendations\n        if (latest.cluster && latest.cluster.healthyNodes < latest.cluster.totalNodes) {\n            recommendations.push({\n                type: 'CLUSTER',\n                message: 'Some cluster nodes are unhealthy - check network connectivity',\n                priority: 'high'\n            });\n        }\n        \n        // Replication recommendations\n        if (latest.replication && latest.replication.replicationLag > 1000) {\n            recommendations.push({\n                type: 'REPLICATION',\n                message: 'High replication lag detected - check network or increase resources',\n                priority: 'medium'\n            });\n        }\n        \n        return recommendations;\n    }\n\n    // Calculate percentile\n    percentile(values, p) {\n        const sorted = [...values].sort((a, b) => a - b);\n        const index = Math.ceil(sorted.length * p) - 1;\n        return sorted[index];\n    }\n\n    // Export metrics to different formats\n    async exportMetrics(format = 'json', filepath = null) {\n        const data = {\n            exportTime: new Date().toISOString(),\n            metrics: this.metrics,\n            alerts: this.alerts,\n            summary: this.getAverageMetrics()\n        };\n        \n        let content;\n        let defaultFilename;\n        \n        switch (format.toLowerCase()) {\n            case 'json':\n                content = JSON.stringify(data, null, 2);\n                defaultFilename = `metrics-${Date.now()}.json`;\n                break;\n                \n            case 'csv':\n                content = this.metricsToCSV(this.metrics);\n                defaultFilename = `metrics-${Date.now()}.csv`;\n                break;\n                \n            case 'prometheus':\n                content = this.metricsToPrometheus(this.metrics[this.metrics.length - 1]);\n                defaultFilename = `metrics-${Date.now()}.prom`;\n                break;\n                \n            default:\n                throw new Error(`Unsupported format: ${format}`);\n        }\n        \n        const outputPath = filepath || defaultFilename;\n        await fs.writeFile(outputPath, content);\n        \n        console.log(`Metrics exported to: ${outputPath}`);\n        return outputPath;\n    }\n\n    // Convert metrics to CSV\n    metricsToCSV(metrics) {\n        const headers = [\n            'timestamp', 'uptime', 'commandsPerSecond', 'memoryUsage',\n            'activeConnections', 'keys', 'health', 'clusterNodes', 'replicationRole'\n        ];\n        \n        const rows = metrics.map(metric => [\n            metric.timestamp,\n            metric.server.uptime,\n            metric.performance.commandsPerSecond,\n            metric.performance.memoryUsage,\n            metric.performance.activeConnections,\n            metric.storage.keys,\n            metric.health,\n            metric.cluster ? metric.cluster.totalNodes : 1,\n            metric.replication ? metric.replication.role : 'standalone'\n        ]);\n        \n        return [headers.join(','), ...rows.map(row => row.join(','))].join('\\n');\n    }\n\n    // Convert metrics to Prometheus format\n    metricsToPrometheus(metric) {\n        if (!metric) return '';\n        \n        const lines = [];\n        \n        // Help and type declarations\n        lines.push('# HELP miniredis_uptime_seconds Server uptime in seconds');\n        lines.push('# TYPE miniredis_uptime_seconds counter');\n        lines.push(`miniredis_uptime_seconds ${Math.floor(metric.server.uptime / 1000)}`);\n        \n        lines.push('# HELP miniredis_commands_per_second Commands processed per second');\n        lines.push('# TYPE miniredis_commands_per_second gauge');\n        lines.push(`miniredis_commands_per_second ${metric.performance.commandsPerSecond}`);\n        \n        lines.push('# HELP miniredis_memory_usage_bytes Memory usage in bytes');\n        lines.push('# TYPE miniredis_memory_usage_bytes gauge');\n        lines.push(`miniredis_memory_usage_bytes ${metric.performance.memoryUsage}`);\n        \n        lines.push('# HELP miniredis_active_connections Active client connections');\n        lines.push('# TYPE miniredis_active_connections gauge');\n        lines.push(`miniredis_active_connections ${metric.performance.activeConnections}`);\n        \n        lines.push('# HELP miniredis_keys_total Total number of keys');\n        lines.push('# TYPE miniredis_keys_total gauge');\n        lines.push(`miniredis_keys_total ${metric.storage.keys}`);\n        \n        if (metric.cluster) {\n            lines.push('# HELP miniredis_cluster_nodes_total Total cluster nodes');\n            lines.push('# TYPE miniredis_cluster_nodes_total gauge');\n            lines.push(`miniredis_cluster_nodes_total ${metric.cluster.totalNodes}`);\n            \n            lines.push('# HELP miniredis_cluster_healthy_nodes Healthy cluster nodes');\n            lines.push('# TYPE miniredis_cluster_healthy_nodes gauge');\n            lines.push(`miniredis_cluster_healthy_nodes ${metric.cluster.healthyNodes}`);\n        }\n        \n        return lines.join('\\n') + '\\n';\n    }\n\n    // Set alert thresholds\n    setThresholds(newThresholds) {\n        this.thresholds = { ...this.thresholds, ...newThresholds };\n        console.log('Alert thresholds updated:', this.thresholds);\n    }\n\n    // Get dashboard data\n    getDashboardData() {\n        const latest = this.getCurrentMetrics();\n        const hourlyAverage = this.getAverageMetrics(60);\n        const recentAlerts = this.getAlerts().slice(-10);\n        \n        return {\n            current: latest,\n            hourlyAverage,\n            alerts: recentAlerts,\n            trends: this.calculateTrends(),\n            health: this.server.getHealthStatus()\n        };\n    }\n\n    // Calculate trends\n    calculateTrends() {\n        if (this.metrics.length < 2) return null;\n        \n        const recent = this.metrics.slice(-10);\n        const older = this.metrics.slice(-20, -10);\n        \n        if (older.length === 0) return null;\n        \n        const recentAvg = {\n            commandsPerSecond: recent.reduce((sum, m) => sum + m.performance.commandsPerSecond, 0) / recent.length,\n            memoryUsage: recent.reduce((sum, m) => sum + m.performance.memoryUsage, 0) / recent.length\n        };\n        \n        const olderAvg = {\n            commandsPerSecond: older.reduce((sum, m) => sum + m.performance.commandsPerSecond, 0) / older.length,\n            memoryUsage: older.reduce((sum, m) => sum + m.performance.memoryUsage, 0) / older.length\n        };\n        \n        return {\n            commandsPerSecond: {\n                trend: recentAvg.commandsPerSecond > olderAvg.commandsPerSecond ? 'up' : 'down',\n                change: ((recentAvg.commandsPerSecond - olderAvg.commandsPerSecond) / olderAvg.commandsPerSecond * 100).toFixed(2) + '%'\n            },\n            memoryUsage: {\n                trend: recentAvg.memoryUsage > olderAvg.memoryUsage ? 'up' : 'down',\n                change: ((recentAvg.memoryUsage - olderAvg.memoryUsage) / olderAvg.memoryUsage * 100).toFixed(2) + '%'\n            }\n        };\n    }\n}\n\n/**\n * Configuration Manager\n */\nclass ConfigurationManager {\n    constructor(configFile = 'miniredis.conf') {\n        this.configFile = configFile;\n        this.config = new Map();\n        this.watchers = new Map();\n    }\n\n    // Load configuration from file\n    async loadConfig() {\n        try {\n            const data = await fs.readFile(this.configFile, 'utf8');\n            const lines = data.split('\\n');\n            \n            for (const line of lines) {\n                const trimmed = line.trim();\n                if (trimmed && !trimmed.startsWith('#')) {\n                    const [key, ...valueParts] = trimmed.split(' ');\n                    const value = valueParts.join(' ');\n                    this.config.set(key, value);\n                }\n            }\n            \n            console.log(`Configuration loaded from ${this.configFile}`);\n        } catch (error) {\n            if (error.code !== 'ENOENT') {\n                console.error('Failed to load config:', error);\n            }\n        }\n    }\n\n    // Save configuration to file\n    async saveConfig() {\n        const lines = [];\n        lines.push('# MiniRedis Configuration File');\n        lines.push(`# Generated on ${new Date().toISOString()}`);\n        lines.push('');\n        \n        for (const [key, value] of this.config) {\n            lines.push(`${key} ${value}`);\n        }\n        \n        await fs.writeFile(this.configFile, lines.join('\\n'));\n        console.log(`Configuration saved to ${this.configFile}`);\n    }\n\n    // Get configuration value\n    get(key, defaultValue = null) {\n        return this.config.get(key) || defaultValue;\n    }\n\n    // Set configuration value\n    set(key, value) {\n        const oldValue = this.config.get(key);\n        this.config.set(key, value);\n        \n        // Notify watchers\n        const watchers = this.watchers.get(key) || [];\n        for (const watcher of watchers) {\n            watcher(key, value, oldValue);\n        }\n    }\n\n    // Watch for configuration changes\n    watch(key, callback) {\n        if (!this.watchers.has(key)) {\n            this.watchers.set(key, []);\n        }\n        this.watchers.get(key).push(callback);\n    }\n\n    // Get all configuration\n    getAll() {\n        return Object.fromEntries(this.config);\n    }\n\n    // Reset to defaults\n    reset() {\n        this.config.clear();\n        this.setDefaults();\n    }\n\n    // Set default configuration\n    setDefaults() {\n        const defaults = {\n            'port': '6379',\n            'host': 'localhost',\n            'cluster': 'true',\n            'replication-factor': '2',\n            'persistence': 'true',\n            'aof-sync-policy': 'everysec',\n            'snapshot-interval': '0 */6 * * *',\n            'max-clients': '10000',\n            'timeout': '0',\n            'log-level': 'info',\n            'data-dir': './data'\n        };\n        \n        for (const [key, value] of Object.entries(defaults)) {\n            if (!this.config.has(key)) {\n                this.config.set(key, value);\n            }\n        }\n    }\n}\n\nmodule.exports = {\n    MonitoringManager,\n    ConfigurationManager\n};"}}
</function_calls>

<function_calls>
<invoke name="mark_todo_as_done">
<parameter name="todo_ids">["52482e21-670c-4918-9822-7b4ca1d852b4", "537d0eec-a056-4fbd-93c9-1791c9318144", "e87a873e-bce1-46fc-bdfd-b276cd2404ef", "227772f2-e952-4be6-9665-bf74a9a9ee84"]
</invoke>
