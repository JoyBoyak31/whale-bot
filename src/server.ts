// src/server.ts - Combined optimized server
import express from 'express';
import cors from 'cors';
import helmet from 'helmet';
import { logger } from './utils/logger';

// Import both monitoring systems
import { startOptimizedMonitoring } from './monitor-no-db';

const app = express();
const PORT = process.env.PORT || 'https://whale-bot-5m2d.onrender.com';

// Middleware
app.use(helmet());
app.use(cors());
app.use(express.json());

// Health check endpoint
app.get('/health', (req, res) => {
  res.json({
    status: 'healthy',
    timestamp: new Date().toISOString(),
    mode: 'Optimized RPC Polling',
    uptime: process.uptime()
  });
});

// Status endpoint
app.get('/status', (req, res) => {
  res.json({
    mode: 'Optimized Whale Monitoring',
    method: 'RPC Polling (Cost Efficient)',
    whales: 403,
    isRunning: true
  });
});

// Start monitoring
async function startServer() {
  try {
    // Start the optimized whale monitoring
    logger.info('Starting optimized whale monitoring server...');
    
    // This runs your existing monitor-no-db logic
    startOptimizedMonitoring();
    
    // Start Express server
    app.listen(PORT, () => {
      logger.info(`Server running on port ${PORT}`);
      console.log(`
🚀 WHALE MONITOR SERVER STARTED
📊 Method: Optimized RPC Polling  
🐋 Wallets: 403 whales monitored
💰 Cost: ~$20-50/month (vs $200+ with streams)
🎯 Efficiency: Targeted wallet polling
📡 Health: http://localhost:${PORT}/health
      `);
    });

  } catch (error) {
    logger.error('Failed to start server:', error);
    process.exit(1);
  }
}

startServer();