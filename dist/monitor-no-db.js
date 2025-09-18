"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.OptimizedWhaleMonitor = void 0;
exports.startOptimizedMonitoring = startOptimizedMonitoring;
const dotenv_1 = __importDefault(require("dotenv"));
const axios_1 = __importDefault(require("axios"));
const fs = __importStar(require("fs"));
const path = __importStar(require("path"));
const logger_1 = require("./utils/logger");
dotenv_1.default.config();
class OptimizedWhaleMonitor {
    constructor() {
        this.manualWallets = [];
        this.isMonitoring = false;
        this.batchSize = 10;
        this.checkInterval = 180000;
        this.requestDelay = 200;
        this.solPriceCache = { price: 150, lastUpdate: 0 };
        this.marketDataCache = new Map();
        this.rugCheckCache = new Map();
        this.rpcEndpoints = [
            process.env.QUICKNODE_ENDPOINT || 'https://api.mainnet-beta.solana.com',
            'https://solana-api.projectserum.com',
            'https://rpc.ankr.com/solana'
        ];
        this.currentRpcIndex = 0;
        this.consensusTracking = new Map();
        logger_1.logger.info('🚀 OPTIMIZED Whale Monitor initialized');
    }
    getNextRpcEndpoint() {
        const endpoint = this.rpcEndpoints[this.currentRpcIndex];
        this.currentRpcIndex = (this.currentRpcIndex + 1) % this.rpcEndpoints.length;
        return endpoint;
    }
    async processWalletBatch(walletBatch) {
        const rpcEndpoint = this.getNextRpcEndpoint();
        try {
            const batchRequests = walletBatch.map((wallet, index) => ({
                jsonrpc: '2.0',
                id: index,
                method: 'getSignaturesForAddress',
                params: [
                    wallet.address,
                    { limit: 5 }
                ]
            }));
            const response = await axios_1.default.post(rpcEndpoint, batchRequests, {
                timeout: 10000,
                headers: { 'Content-Type': 'application/json' }
            });
            if (Array.isArray(response.data)) {
                for (let i = 0; i < response.data.length; i++) {
                    const result = response.data[i];
                    if (result.result && result.result.length > 0) {
                        await this.processWalletTransactions(walletBatch[i], result.result.slice(0, 2));
                    }
                }
            }
        }
        catch (error) {
            logger_1.logger.warn(`RPC batch failed for ${rpcEndpoint}, trying next...`);
        }
    }
    async processWalletTransactions(wallet, signatures) {
        for (const sig of signatures) {
            try {
                const txTime = new Date(sig.blockTime * 1000);
                const timeDiff = Date.now() - txTime.getTime();
                if (timeDiff > 10 * 60 * 1000)
                    continue;
                const txData = await this.getTransactionDetails(sig.signature);
                if (txData) {
                    const purchase = await this.parseTransaction(txData, wallet);
                    if (purchase) {
                        await this.handlePurchase(purchase);
                    }
                }
                await new Promise(resolve => setTimeout(resolve, 100));
            }
            catch (error) {
                logger_1.logger.warn(`Error processing transaction: ${error.message}`);
            }
        }
    }
    async getTransactionDetails(signature) {
        const rpcEndpoint = this.getNextRpcEndpoint();
        try {
            const response = await axios_1.default.post(rpcEndpoint, {
                jsonrpc: '2.0',
                id: 1,
                method: 'getTransaction',
                params: [signature, { encoding: 'json', maxSupportedTransactionVersion: 0 }]
            }, {
                timeout: 8000,
                headers: { 'Content-Type': 'application/json' }
            });
            return response.data.result;
        }
        catch (error) {
            return null;
        }
    }
    async parseTransaction(txData, wallet) {
        try {
            if (!txData.meta || txData.meta.err)
                return null;
            const preTokenBalances = txData.meta.preTokenBalances || [];
            const postTokenBalances = txData.meta.postTokenBalances || [];
            for (const postBalance of postTokenBalances) {
                if (postBalance.owner === wallet.address) {
                    const preBalance = preTokenBalances.find(pre => pre.accountIndex === postBalance.accountIndex);
                    const preAmount = preBalance ? parseFloat(preBalance.uiTokenAmount.uiAmountString || '0') : 0;
                    const postAmount = parseFloat(postBalance.uiTokenAmount.uiAmountString || '0');
                    if (postAmount > preAmount) {
                        const tokenMint = postBalance.mint;
                        const solSpent = this.calculateSolSpent(txData, wallet.address);
                        if (solSpent > 0.01) {
                            return {
                                walletAddress: wallet.address,
                                walletName: wallet.name,
                                tokenMint,
                                amountSol: solSpent,
                                amountUsd: solSpent * this.getCurrentSolPrice(),
                                signature: txData.transaction.signatures[0],
                                timestamp: new Date(),
                                winrate: wallet.winrate
                            };
                        }
                    }
                }
            }
            return null;
        }
        catch (error) {
            return null;
        }
    }
    calculateSolSpent(txData, walletAddress) {
        try {
            const accountKeys = txData.transaction.message.accountKeys;
            const walletIndex = accountKeys.findIndex(key => key === walletAddress);
            if (walletIndex === -1)
                return 0;
            const preBalance = txData.meta.preBalances[walletIndex];
            const postBalance = txData.meta.postBalances[walletIndex];
            return (preBalance - postBalance) / 1000000000;
        }
        catch (error) {
            return 0;
        }
    }
    getCurrentSolPrice() {
        const now = Date.now();
        if (now - this.solPriceCache.lastUpdate > 300000) {
            this.updateSolPrice();
        }
        return this.solPriceCache.price;
    }
    async updateSolPrice() {
        try {
            const response = await axios_1.default.get('https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd', { timeout: 5000 });
            if (response.data?.solana?.usd) {
                this.solPriceCache.price = response.data.solana.usd;
                this.solPriceCache.lastUpdate = Date.now();
            }
        }
        catch (error) {
            logger_1.logger.warn('SOL price update failed, using cached value');
        }
    }
    async handlePurchase(purchase) {
        try {
            this.addToConsensusTracking(purchase);
            if (purchase.amountUsd >= 50) {
                logger_1.logger.info(`💰 WHALE PURCHASE: ${purchase.walletName} bought ${purchase.amountUsd.toFixed(0)} USD of token ${purchase.tokenMint.substring(0, 8)}`);
                await this.sendTelegramAlert(purchase);
            }
        }
        catch (error) {
            logger_1.logger.warn('Error handling purchase:', error.message);
        }
    }
    addToConsensusTracking(purchase) {
        const tokenMint = purchase.tokenMint;
        if (!this.consensusTracking.has(tokenMint)) {
            this.consensusTracking.set(tokenMint, []);
        }
        const purchases = this.consensusTracking.get(tokenMint);
        purchases.push(purchase);
        const cutoff = Date.now() - 30 * 60 * 1000;
        const filtered = purchases.filter(p => p.timestamp.getTime() > cutoff);
        this.consensusTracking.set(tokenMint, filtered);
        if (filtered.length >= 3) {
            this.handleConsensus(tokenMint, filtered);
        }
    }
    async handleConsensus(tokenMint, purchases) {
        logger_1.logger.info(`🐋 CONSENSUS DETECTED: ${purchases.length} whales bought ${tokenMint.substring(0, 8)}`);
        await this.sendConsensusAlert(tokenMint, purchases);
        this.consensusTracking.delete(tokenMint);
    }
    async sendTelegramAlert(purchase) {
        logger_1.logger.info(`📱 Telegram alert: ${purchase.walletName} - $${purchase.amountUsd.toFixed(0)}`);
    }
    async sendConsensusAlert(tokenMint, purchases) {
        const totalAmount = purchases.reduce((sum, p) => sum + p.amountUsd, 0);
        logger_1.logger.info(`📱 CONSENSUS ALERT: ${purchases.length} whales, total $${totalAmount.toFixed(0)} on token ${tokenMint.substring(0, 8)}`);
    }
    async loadWallets() {
        try {
            const configPath = path.join(process.cwd(), 'manualWallets.json');
            const configData = fs.readFileSync(configPath, 'utf8');
            const config = JSON.parse(configData);
            this.manualWallets = config.manualWallets.filter(w => w.enabled);
            logger_1.logger.info(`✅ Loaded ${this.manualWallets.length} whale wallets`);
        }
        catch (error) {
            logger_1.logger.error('Failed to load wallets:', error);
            this.manualWallets = [];
        }
    }
    async start() {
        if (this.isMonitoring)
            return;
        await this.loadWallets();
        if (this.manualWallets.length === 0) {
            logger_1.logger.error('No wallets configured!');
            return;
        }
        this.isMonitoring = true;
        logger_1.logger.info(`🚀 OPTIMIZED monitoring started: ${this.manualWallets.length} wallets, ${this.checkInterval / 1000}s intervals`);
        this.monitoringLoop();
    }
    async monitoringLoop() {
        while (this.isMonitoring) {
            try {
                logger_1.logger.info(`🔍 Checking ${this.manualWallets.length} wallets...`);
                for (let i = 0; i < this.manualWallets.length; i += this.batchSize) {
                    const batch = this.manualWallets.slice(i, i + this.batchSize);
                    await this.processWalletBatch(batch);
                    await new Promise(resolve => setTimeout(resolve, this.requestDelay));
                }
                logger_1.logger.info(`✅ Batch processing complete, waiting ${this.checkInterval / 1000}s...`);
            }
            catch (error) {
                logger_1.logger.error('Monitoring loop error:', error);
            }
            await new Promise(resolve => setTimeout(resolve, this.checkInterval));
        }
    }
    stop() {
        this.isMonitoring = false;
        logger_1.logger.info('🛑 Monitoring stopped');
    }
    getStatus() {
        return {
            isMonitoring: this.isMonitoring,
            walletCount: this.manualWallets.length,
            solPrice: this.getCurrentSolPrice(),
            consensusTracking: this.consensusTracking.size,
            mode: 'Optimized RPC Polling'
        };
    }
}
exports.OptimizedWhaleMonitor = OptimizedWhaleMonitor;
async function startOptimizedMonitoring() {
    const monitor = new OptimizedWhaleMonitor();
    try {
        await monitor.start();
        process.on('SIGINT', () => {
            logger_1.logger.info('Shutting down...');
            monitor.stop();
            process.exit(0);
        });
    }
    catch (error) {
        logger_1.logger.error('Failed to start monitoring:', error);
        process.exit(1);
    }
}
if (require.main === module) {
    startOptimizedMonitoring();
}
