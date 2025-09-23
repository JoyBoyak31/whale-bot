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
exports.SuperOptimizedWhaleMonitor = void 0;
exports.startOptimizedMonitoring = startOptimizedMonitoring;
const dotenv_1 = __importDefault(require("dotenv"));
const axios_1 = __importDefault(require("axios"));
const fs = __importStar(require("fs"));
const path = __importStar(require("path"));
const logger_1 = require("./utils/logger");
dotenv_1.default.config();
class SuperOptimizedWhaleMonitor {
    constructor() {
        this.manualWallets = [];
        this.walletTiers = [];
        this.isMonitoring = false;
        this.batchSize = 8;
        this.requestDelay = 300;
        this.maxConcurrentRequests = 3;
        this.solPriceCache = { price: 150, lastUpdate: 0, updateInterval: 600000 };
        this.transactionCache = new Map();
        this.walletLastCheck = new Map();
        this.rpcEndpoints = [
            process.env.QUICKNODE_ENDPOINT || 'https://api.mainnet-beta.solana.com',
            'https://api.mainnet-beta.solana.com',
            'https://solana-mainnet.g.alchemy.com/v2/demo',
            'https://rpc.ankr.com/solana'
        ];
        this.currentRpcIndex = 0;
        this.rpcFailureCount = new Map();
        this.stats = {
            totalRequests: 0,
            successfulRequests: 0,
            cachedResponses: 0,
            purchasesFound: 0,
            consensusDetected: 0,
            lastReset: Date.now()
        };
        this.transactionDataCache = new Map();
        this.consensusTracking = new Map();
        logger_1.logger.info('🚀 SUPER OPTIMIZED Whale Monitor initialized');
        this.setupWalletTiers();
    }
    setupWalletTiers() {
    }
    categorizeWalletsByPerformance() {
        const highPerformanceWallets = this.manualWallets.filter(w => {
            const winRate = parseFloat(w.winrate?.replace('%', '') || '0');
            return winRate >= 80;
        });
        const mediumPerformanceWallets = this.manualWallets.filter(w => {
            const winRate = parseFloat(w.winrate?.replace('%', '') || '0');
            return winRate >= 60 && winRate < 80;
        });
        const lowPerformanceWallets = this.manualWallets.filter(w => {
            const winRate = parseFloat(w.winrate?.replace('%', '') || '0');
            return winRate < 60;
        });
        this.walletTiers = [
            {
                wallets: highPerformanceWallets,
                checkInterval: 120000,
                priority: 'HIGH'
            },
            {
                wallets: mediumPerformanceWallets,
                checkInterval: 240000,
                priority: 'MEDIUM'
            },
            {
                wallets: lowPerformanceWallets,
                checkInterval: 480000,
                priority: 'LOW'
            }
        ];
        logger_1.logger.info(`Wallet tiers: HIGH(${highPerformanceWallets.length}) MEDIUM(${mediumPerformanceWallets.length}) LOW(${lowPerformanceWallets.length})`);
    }
    getNextRpcEndpoint() {
        const availableEndpoints = this.rpcEndpoints.filter(endpoint => (this.rpcFailureCount.get(endpoint) || 0) < 3);
        if (availableEndpoints.length === 0) {
            this.rpcFailureCount.clear();
            logger_1.logger.warn('All RPC endpoints failed, resetting counters');
        }
        const endpoint = availableEndpoints[this.currentRpcIndex % availableEndpoints.length];
        this.currentRpcIndex++;
        return endpoint;
    }
    recordRpcFailure(endpoint) {
        const currentCount = this.rpcFailureCount.get(endpoint) || 0;
        this.rpcFailureCount.set(endpoint, currentCount + 1);
    }
    recordRpcSuccess(endpoint) {
        this.rpcFailureCount.delete(endpoint);
    }
    isTransactionAlreadyProcessed(signature) {
        const cached = this.transactionCache.get(signature);
        if (cached) {
            if (Date.now() - cached.timestamp > 3600000) {
                this.transactionCache.delete(signature);
                return false;
            }
            return cached.processed;
        }
        return false;
    }
    markTransactionAsProcessed(signature) {
        this.transactionCache.set(signature, {
            timestamp: Date.now(),
            processed: true
        });
        if (this.transactionCache.size > 1000) {
            this.cleanupTransactionCache();
        }
    }
    cleanupTransactionCache() {
        const cutoff = Date.now() - 3600000;
        for (const [signature, data] of this.transactionCache.entries()) {
            if (data.timestamp < cutoff) {
                this.transactionCache.delete(signature);
            }
        }
    }
    shouldCheckWallet(walletAddress, tier) {
        const lastCheck = this.walletLastCheck.get(walletAddress) || 0;
        const timeSinceLastCheck = Date.now() - lastCheck;
        return timeSinceLastCheck >= tier.checkInterval;
    }
    async processWalletTierWithSemaphore(tier) {
        const semaphore = this.createSemaphore(this.maxConcurrentRequests);
        const promises = [];
        for (let i = 0; i < tier.wallets.length; i += this.batchSize) {
            const batch = tier.wallets.slice(i, i + this.batchSize);
            const batchPromise = semaphore.acquire().then(async (release) => {
                try {
                    await this.processWalletBatch(batch, tier);
                }
                finally {
                    release();
                }
            });
            promises.push(batchPromise);
            if (i + this.batchSize < tier.wallets.length) {
                await new Promise(resolve => setTimeout(resolve, this.requestDelay));
            }
        }
        await Promise.all(promises);
    }
    createSemaphore(maxConcurrent) {
        let current = 0;
        const queue = [];
        return {
            acquire: () => {
                return new Promise(resolve => {
                    const release = () => {
                        current--;
                        if (queue.length > 0) {
                            const next = queue.shift();
                            next();
                        }
                    };
                    if (current < maxConcurrent) {
                        current++;
                        resolve(release);
                    }
                    else {
                        queue.push(() => {
                            current++;
                            resolve(release);
                        });
                    }
                });
            }
        };
    }
    async processWalletBatch(walletBatch, tier) {
        const rpcEndpoint = this.getNextRpcEndpoint();
        const walletsToCheck = walletBatch.filter(wallet => this.shouldCheckWallet(wallet.address, tier));
        if (walletsToCheck.length === 0) {
            logger_1.logger.info(`Skipping ${tier.priority} tier batch - no wallets need checking`);
            return;
        }
        this.stats.totalRequests++;
        try {
            await Promise.all(walletsToCheck.map(async (wallet, index) => {
                await new Promise(resolve => setTimeout(resolve, index * 100));
                await this.processIndividualWallet(wallet, rpcEndpoint, tier);
            }));
            this.stats.successfulRequests++;
            this.recordRpcSuccess(rpcEndpoint);
        }
        catch (error) {
            logger_1.logger.warn(`${tier.priority} tier batch failed for ${rpcEndpoint}: ${error.message}`);
            this.recordRpcFailure(rpcEndpoint);
        }
    }
    async processIndividualWallet(wallet, rpcEndpoint, tier) {
        try {
            const response = await axios_1.default.post(rpcEndpoint, {
                jsonrpc: '2.0',
                id: Math.random(),
                method: 'getSignaturesForAddress',
                params: [
                    wallet.address,
                    {
                        limit: tier.priority === 'HIGH' ? 3 : 2,
                        commitment: 'confirmed'
                    }
                ]
            }, {
                timeout: 6000,
                headers: { 'Content-Type': 'application/json' }
            });
            this.walletLastCheck.set(wallet.address, Date.now());
            if (response.data?.result && response.data.result.length > 0) {
                const recentSignatures = response.data.result.filter(sig => {
                    const txTime = new Date(sig.blockTime * 1000);
                    const timeDiff = Date.now() - txTime.getTime();
                    return timeDiff < 15 * 60 * 1000 && !this.isTransactionAlreadyProcessed(sig.signature);
                });
                if (recentSignatures.length > 0) {
                    await this.processWalletTransactions(wallet, recentSignatures);
                }
            }
        }
        catch (error) {
            logger_1.logger.warn(`Failed to check wallet ${wallet.name}: ${error.message}`);
        }
    }
    async processWalletTransactions(wallet, signatures) {
        for (const sig of signatures) {
            try {
                this.markTransactionAsProcessed(sig.signature);
                const txData = await this.getTransactionDetailsWithCache(sig.signature);
                if (txData) {
                    const purchase = await this.parseTransaction(txData, wallet);
                    if (purchase) {
                        this.stats.purchasesFound++;
                        await this.handlePurchase(purchase);
                    }
                }
                await new Promise(resolve => setTimeout(resolve, 50));
            }
            catch (error) {
                logger_1.logger.warn(`Error processing transaction ${sig.signature}: ${error.message}`);
            }
        }
    }
    async getTransactionDetailsWithCache(signature) {
        const cached = this.transactionDataCache.get(signature);
        if (cached && Date.now() - cached.timestamp < 300000) {
            this.stats.cachedResponses++;
            return cached.data;
        }
        const rpcEndpoint = this.getNextRpcEndpoint();
        try {
            const response = await axios_1.default.post(rpcEndpoint, {
                jsonrpc: '2.0',
                id: Math.random(),
                method: 'getTransaction',
                params: [signature, {
                        encoding: 'json',
                        maxSupportedTransactionVersion: 0,
                        commitment: 'confirmed'
                    }]
            }, {
                timeout: 5000,
                headers: { 'Content-Type': 'application/json' }
            });
            const result = response.data.result;
            if (result) {
                this.transactionDataCache.set(signature, {
                    data: result,
                    timestamp: Date.now()
                });
                if (this.transactionDataCache.size > 100) {
                    this.cleanupTransactionDataCache();
                }
            }
            return result;
        }
        catch (error) {
            return null;
        }
    }
    cleanupTransactionDataCache() {
        const cutoff = Date.now() - 300000;
        for (const [signature, data] of this.transactionDataCache.entries()) {
            if (data.timestamp < cutoff) {
                this.transactionDataCache.delete(signature);
            }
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
                                winrate: wallet.winrate,
                                tier: this.getWalletTier(wallet.address)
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
    getWalletTier(walletAddress) {
        for (const tier of this.walletTiers) {
            if (tier.wallets.some(w => w.address === walletAddress)) {
                return tier.priority;
            }
        }
        return 'UNKNOWN';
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
        if (now - this.solPriceCache.lastUpdate > this.solPriceCache.updateInterval) {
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
                logger_1.logger.info(`SOL price updated: $${this.solPriceCache.price.toFixed(2)}`);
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
                logger_1.logger.info(`💰 ${purchase.tier} WHALE: ${purchase.walletName} bought $${purchase.amountUsd.toFixed(0)} of ${purchase.tokenMint.substring(0, 8)}`);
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
            this.stats.consensusDetected++;
            this.handleConsensus(tokenMint, filtered);
        }
    }
    async handleConsensus(tokenMint, purchases) {
        const tierCounts = purchases.reduce((acc, p) => {
            acc[p.tier] = (acc[p.tier] || 0) + 1;
            return acc;
        }, {});
        logger_1.logger.info(`🐋 CONSENSUS: ${purchases.length} whales bought ${tokenMint.substring(0, 8)} | Tiers: ${JSON.stringify(tierCounts)}`);
        await this.sendConsensusAlert(tokenMint, purchases);
        this.consensusTracking.delete(tokenMint);
    }
    async sendTelegramAlert(purchase) {
        logger_1.logger.info(`📱 TG Alert: ${purchase.walletName} (${purchase.tier}) - $${purchase.amountUsd.toFixed(0)}`);
    }
    async sendConsensusAlert(tokenMint, purchases) {
        const totalAmount = purchases.reduce((sum, p) => sum + p.amountUsd, 0);
        logger_1.logger.info(`📱 CONSENSUS ALERT: ${purchases.length} whales, $${totalAmount.toFixed(0)} total on ${tokenMint.substring(0, 8)}`);
    }
    logPerformanceStats() {
        const uptime = Date.now() - this.stats.lastReset;
        const successRate = (this.stats.successfulRequests / this.stats.totalRequests * 100).toFixed(1);
        logger_1.logger.info(`📊 STATS: Requests: ${this.stats.totalRequests} | Success: ${successRate}% | Cached: ${this.stats.cachedResponses} | Purchases: ${this.stats.purchasesFound} | Consensus: ${this.stats.consensusDetected} | Uptime: ${Math.floor(uptime / 60000)}m`);
    }
    async loadWallets() {
        try {
            const configPath = path.join(process.cwd(), 'manualWallets.json');
            const configData = fs.readFileSync(configPath, 'utf8');
            const config = JSON.parse(configData);
            this.manualWallets = config.manualWallets.filter(w => w.enabled);
            this.categorizeWalletsByPerformance();
            logger_1.logger.info(`✅ Loaded ${this.manualWallets.length} whale wallets in ${this.walletTiers.length} tiers`);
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
        logger_1.logger.info(`🚀 SUPER OPTIMIZED monitoring started with tier-based checking`);
        setInterval(() => this.logPerformanceStats(), 300000);
        this.walletTiers.forEach(tier => {
            this.startTierMonitoring(tier);
        });
    }
    async startTierMonitoring(tier) {
        const monitorTier = async () => {
            while (this.isMonitoring) {
                try {
                    logger_1.logger.info(`🔍 Checking ${tier.priority} tier: ${tier.wallets.length} wallets`);
                    await this.processWalletTierWithSemaphore(tier);
                    logger_1.logger.info(`✅ ${tier.priority} tier complete, next check in ${tier.checkInterval / 1000}s`);
                }
                catch (error) {
                    logger_1.logger.error(`${tier.priority} tier monitoring error:`, error);
                }
                await new Promise(resolve => setTimeout(resolve, tier.checkInterval));
            }
        };
        setTimeout(monitorTier, tier.priority === 'HIGH' ? 0 : tier.priority === 'MEDIUM' ? 30000 : 60000);
    }
    stop() {
        this.isMonitoring = false;
        this.logPerformanceStats();
        logger_1.logger.info('🛑 Super optimized monitoring stopped');
    }
    getStatus() {
        return {
            isMonitoring: this.isMonitoring,
            walletTiers: this.walletTiers.map(t => ({
                priority: t.priority,
                count: t.wallets.length,
                interval: t.checkInterval / 1000 + 's'
            })),
            solPrice: this.getCurrentSolPrice(),
            consensusTracking: this.consensusTracking.size,
            cacheStats: {
                transactionCache: this.transactionCache.size,
                transactionDataCache: this.transactionDataCache.size,
                walletLastCheck: this.walletLastCheck.size
            },
            stats: this.stats,
            mode: 'Super Optimized Tier-Based RPC Polling'
        };
    }
}
exports.SuperOptimizedWhaleMonitor = SuperOptimizedWhaleMonitor;
async function startOptimizedMonitoring() {
    const monitor = new SuperOptimizedWhaleMonitor();
    try {
        await monitor.start();
        process.on('SIGINT', () => {
            logger_1.logger.info('Shutting down super optimized monitor...');
            monitor.stop();
            process.exit(0);
        });
    }
    catch (error) {
        logger_1.logger.error('Failed to start super optimized monitoring:', error);
        process.exit(1);
    }
}
if (require.main === module) {
    startOptimizedMonitoring();
}
