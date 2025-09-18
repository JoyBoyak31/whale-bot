"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const express_1 = __importDefault(require("express"));
const cors_1 = __importDefault(require("cors"));
const helmet_1 = __importDefault(require("helmet"));
const logger_1 = require("./utils/logger");
const monitor_no_db_1 = require("./monitor-no-db");
const app = (0, express_1.default)();
const PORT = process.env.PORT || 3000;
app.use((0, helmet_1.default)());
app.use((0, cors_1.default)());
app.use(express_1.default.json());
app.get('/health', (req, res) => {
    res.json({
        status: 'healthy',
        timestamp: new Date().toISOString(),
        mode: 'Optimized RPC Polling',
        uptime: process.uptime()
    });
});
app.get('/status', (req, res) => {
    res.json({
        mode: 'Optimized Whale Monitoring',
        method: 'RPC Polling (Cost Efficient)',
        whales: 403,
        isRunning: true
    });
});
async function startServer() {
    try {
        logger_1.logger.info('Starting optimized whale monitoring server...');
        (0, monitor_no_db_1.startOptimizedMonitoring)();
        app.listen(PORT, () => {
            logger_1.logger.info(`Server running on port ${PORT}`);
            console.log(`
🚀 WHALE MONITOR SERVER STARTED
📊 Method: Optimized RPC Polling  
🐋 Wallets: 403 whales monitored
💰 Cost: ~$20-50/month (vs $200+ with streams)
🎯 Efficiency: Targeted wallet polling
📡 Health: http://localhost:${PORT}/health
      `);
        });
    }
    catch (error) {
        logger_1.logger.error('Failed to start server:', error);
        process.exit(1);
    }
}
startServer();
