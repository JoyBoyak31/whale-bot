// src/monitor-no-db.ts - SUPER OPTIMIZED COST-EFFICIENT VERSION
import dotenv from 'dotenv';
import axios from 'axios';
import * as fs from 'fs';
import * as path from 'path';
import { logger } from './utils/logger';

dotenv.config();

interface WalletTier {
  wallets: any[];
  checkInterval: number;
  priority: string;
}

export class SuperOptimizedWhaleMonitor {
  private manualWallets: any[] = [];
  private walletTiers: WalletTier[] = [];
  private isMonitoring = false;
  
  // Smart batching configuration
  private batchSize = 8; // Reduced for better rate limit handling
  private requestDelay = 300; // Increased delay between requests
  private maxConcurrentRequests = 3; // Limit concurrent requests
  
  // Advanced caching system
  private solPriceCache = { price: 150, lastUpdate: 0, updateInterval: 600000 }; // 10 minutes
  private transactionCache = new Map<string, { timestamp: number, processed: boolean }>();
  private walletLastCheck = new Map<string, number>();
  
  // Optimized RPC configuration
  private rpcEndpoints = [
    process.env.QUICKNODE_ENDPOINT || 'https://api.mainnet-beta.solana.com',
    'https://api.mainnet-beta.solana.com',
    'https://solana-mainnet.g.alchemy.com/v2/demo',
    'https://rpc.ankr.com/solana'
  ];
  private currentRpcIndex = 0;
  private rpcFailureCount = new Map<string, number>();
  
  // Performance tracking
  private stats = {
    totalRequests: 0,
    successfulRequests: 0,
    cachedResponses: 0,
    purchasesFound: 0,
    consensusDetected: 0,
    lastReset: Date.now()
  };

  constructor() {
    logger.info('🚀 SUPER OPTIMIZED Whale Monitor initialized');
    this.setupWalletTiers();
  }

  // Tier-based monitoring: High-win-rate wallets checked more frequently
  private setupWalletTiers(): void {
    // This will be called after loading wallets
  }

  private categorizeWalletsByPerformance(): void {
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
        checkInterval: 120000, // 2 minutes for high performers
        priority: 'HIGH'
      },
      {
        wallets: mediumPerformanceWallets,
        checkInterval: 240000, // 4 minutes for medium performers
        priority: 'MEDIUM'
      },
      {
        wallets: lowPerformanceWallets,
        checkInterval: 480000, // 8 minutes for low performers
        priority: 'LOW'
      }
    ];

    logger.info(`Wallet tiers: HIGH(${highPerformanceWallets.length}) MEDIUM(${mediumPerformanceWallets.length}) LOW(${lowPerformanceWallets.length})`);
  }

  // Smart RPC endpoint selection with failure tracking
  private getNextRpcEndpoint(): string {
    const availableEndpoints = this.rpcEndpoints.filter(endpoint => 
      (this.rpcFailureCount.get(endpoint) || 0) < 3
    );

    if (availableEndpoints.length === 0) {
      // Reset failure counts if all endpoints are down
      this.rpcFailureCount.clear();
      logger.warn('All RPC endpoints failed, resetting counters');
    }

    const endpoint = availableEndpoints[this.currentRpcIndex % availableEndpoints.length];
    this.currentRpcIndex++;
    return endpoint;
  }

  private recordRpcFailure(endpoint: string): void {
    const currentCount = this.rpcFailureCount.get(endpoint) || 0;
    this.rpcFailureCount.set(endpoint, currentCount + 1);
  }

  private recordRpcSuccess(endpoint: string): void {
    this.rpcFailureCount.delete(endpoint);
  }

  // Advanced transaction deduplication
  private isTransactionAlreadyProcessed(signature: string): boolean {
    const cached = this.transactionCache.get(signature);
    if (cached) {
      // Remove old cache entries (older than 1 hour)
      if (Date.now() - cached.timestamp > 3600000) {
        this.transactionCache.delete(signature);
        return false;
      }
      return cached.processed;
    }
    return false;
  }

  private markTransactionAsProcessed(signature: string): void {
    this.transactionCache.set(signature, {
      timestamp: Date.now(),
      processed: true
    });

    // Cleanup old entries periodically
    if (this.transactionCache.size > 1000) {
      this.cleanupTransactionCache();
    }
  }

  private cleanupTransactionCache(): void {
    const cutoff = Date.now() - 3600000; // 1 hour
    for (const [signature, data] of this.transactionCache.entries()) {
      if (data.timestamp < cutoff) {
        this.transactionCache.delete(signature);
      }
    }
  }

  // Smart wallet checking with skip logic
  private shouldCheckWallet(walletAddress: string, tier: WalletTier): boolean {
    const lastCheck = this.walletLastCheck.get(walletAddress) || 0;
    const timeSinceLastCheck = Date.now() - lastCheck;
    return timeSinceLastCheck >= tier.checkInterval;
  }

  // Optimized batch processing with semaphore
  private async processWalletTierWithSemaphore(tier: WalletTier): Promise<void> {
    const semaphore = this.createSemaphore(this.maxConcurrentRequests);
    const promises: Promise<void>[] = [];

    for (let i = 0; i < tier.wallets.length; i += this.batchSize) {
      const batch = tier.wallets.slice(i, i + this.batchSize);
      
      const batchPromise = semaphore.acquire().then(async (release) => {
        try {
          await this.processWalletBatch(batch, tier);
        } finally {
          release();
        }
      });

      promises.push(batchPromise);
      
      // Add delay between batch dispatches
      if (i + this.batchSize < tier.wallets.length) {
        await new Promise(resolve => setTimeout(resolve, this.requestDelay));
      }
    }

    await Promise.all(promises);
  }

  private createSemaphore(maxConcurrent: number) {
    let current = 0;
    const queue: (() => void)[] = [];

    return {
      acquire: (): Promise<() => void> => {
        return new Promise(resolve => {
          const release = () => {
            current--;
            if (queue.length > 0) {
              const next = queue.shift()!;
              next();
            }
          };

          if (current < maxConcurrent) {
            current++;
            resolve(release);
          } else {
            queue.push(() => {
              current++;
              resolve(release);
            });
          }
        });
      }
    };
  }

  // Enhanced batch processing with smart filtering
  private async processWalletBatch(walletBatch: any[], tier: WalletTier): Promise<void> {
    const rpcEndpoint = this.getNextRpcEndpoint();
    
    // Filter wallets that actually need checking
    const walletsToCheck = walletBatch.filter(wallet => 
      this.shouldCheckWallet(wallet.address, tier)
    );

    if (walletsToCheck.length === 0) {
      logger.info(`Skipping ${tier.priority} tier batch - no wallets need checking`);
      return;
    }

    this.stats.totalRequests++;

    try {
      await Promise.all(
        walletsToCheck.map(async (wallet, index) => {
          // Stagger individual requests
          await new Promise(resolve => setTimeout(resolve, index * 100));
          await this.processIndividualWallet(wallet, rpcEndpoint, tier);
        })
      );

      this.stats.successfulRequests++;
      this.recordRpcSuccess(rpcEndpoint);

    } catch (error) {
      logger.warn(`${tier.priority} tier batch failed for ${rpcEndpoint}: ${error.message}`);
      this.recordRpcFailure(rpcEndpoint);
    }
  }

  private async processIndividualWallet(wallet: any, rpcEndpoint: string, tier: WalletTier): Promise<void> {
    try {
      const response = await axios.post(rpcEndpoint, {
        jsonrpc: '2.0',
        id: Math.random(),
        method: 'getSignaturesForAddress',
        params: [
          wallet.address,
          { 
            limit: tier.priority === 'HIGH' ? 3 : 2,
            commitment: 'confirmed' // Faster than 'finalized'
          }
        ]
      }, {
        timeout: 6000,
        headers: { 'Content-Type': 'application/json' }
      });

      this.walletLastCheck.set(wallet.address, Date.now());

      if (response.data?.result && response.data.result.length > 0) {
        const recentSignatures = response.data.result.filter(sig => {
          // Only process very recent transactions (last 15 minutes)
          const txTime = new Date(sig.blockTime * 1000);
          const timeDiff = Date.now() - txTime.getTime();
          return timeDiff < 15 * 60 * 1000 && !this.isTransactionAlreadyProcessed(sig.signature);
        });

        if (recentSignatures.length > 0) {
          await this.processWalletTransactions(wallet, recentSignatures);
        }
      }

    } catch (error) {
      logger.warn(`Failed to check wallet ${wallet.name}: ${error.message}`);
    }
  }

  private async processWalletTransactions(wallet: any, signatures: any[]): Promise<void> {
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
        
        // Small delay between transaction processing
        await new Promise(resolve => setTimeout(resolve, 50));
        
      } catch (error) {
        logger.warn(`Error processing transaction ${sig.signature}: ${error.message}`);
      }
    }
  }

  // Cached transaction fetching
  private transactionDataCache = new Map<string, { data: any; timestamp: number }>();

  private async getTransactionDetailsWithCache(signature: string): Promise<any> {
    // Check cache first
    const cached = this.transactionDataCache.get(signature);
    if (cached && Date.now() - cached.timestamp < 300000) { // 5 minute cache
      this.stats.cachedResponses++;
      return cached.data;
    }

    const rpcEndpoint = this.getNextRpcEndpoint();
    
    try {
      const response = await axios.post(rpcEndpoint, {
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

        // Cleanup cache periodically
        if (this.transactionDataCache.size > 100) {
          this.cleanupTransactionDataCache();
        }
      }

      return result;
    } catch (error) {
      return null;
    }
  }

  private cleanupTransactionDataCache(): void {
    const cutoff = Date.now() - 300000; // 5 minutes
    for (const [signature, data] of this.transactionDataCache.entries()) {
      if (data.timestamp < cutoff) {
        this.transactionDataCache.delete(signature);
      }
    }
  }

  // Optimized transaction parsing (unchanged)
  private async parseTransaction(txData: any, wallet: any): Promise<any> {
    try {
      if (!txData.meta || txData.meta.err) return null;

      const preTokenBalances = txData.meta.preTokenBalances || [];
      const postTokenBalances = txData.meta.postTokenBalances || [];

      for (const postBalance of postTokenBalances) {
        if (postBalance.owner === wallet.address) {
          const preBalance = preTokenBalances.find(
            pre => pre.accountIndex === postBalance.accountIndex
          );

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
    } catch (error) {
      return null;
    }
  }

  private getWalletTier(walletAddress: string): string {
    for (const tier of this.walletTiers) {
      if (tier.wallets.some(w => w.address === walletAddress)) {
        return tier.priority;
      }
    }
    return 'UNKNOWN';
  }

  private calculateSolSpent(txData: any, walletAddress: string): number {
    try {
      const accountKeys = txData.transaction.message.accountKeys;
      const walletIndex = accountKeys.findIndex(key => key === walletAddress);
      
      if (walletIndex === -1) return 0;

      const preBalance = txData.meta.preBalances[walletIndex];
      const postBalance = txData.meta.postBalances[walletIndex];
      
      return (preBalance - postBalance) / 1000000000;
    } catch (error) {
      return 0;
    }
  }

  // Enhanced SOL price caching
  private getCurrentSolPrice(): number {
    const now = Date.now();
    if (now - this.solPriceCache.lastUpdate > this.solPriceCache.updateInterval) {
      this.updateSolPrice();
    }
    return this.solPriceCache.price;
  }

  private async updateSolPrice(): Promise<void> {
    try {
      const response = await axios.get(
        'https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd',
        { timeout: 5000 }
      );
      
      if (response.data?.solana?.usd) {
        this.solPriceCache.price = response.data.solana.usd;
        this.solPriceCache.lastUpdate = Date.now();
        logger.info(`SOL price updated: $${this.solPriceCache.price.toFixed(2)}`);
      }
    } catch (error) {
      logger.warn('SOL price update failed, using cached value');
    }
  }

  // Enhanced consensus tracking
  private consensusTracking = new Map<string, any[]>();

  private async handlePurchase(purchase: any): Promise<void> {
    try {
      this.addToConsensusTracking(purchase);
      
      if (purchase.amountUsd >= 50) {
        logger.info(`💰 ${purchase.tier} WHALE: ${purchase.walletName} bought $${purchase.amountUsd.toFixed(0)} of ${purchase.tokenMint.substring(0, 8)}`);
        await this.sendTelegramAlert(purchase);
      }
    } catch (error) {
      logger.warn('Error handling purchase:', error.message);
    }
  }

  private addToConsensusTracking(purchase: any): void {
    const tokenMint = purchase.tokenMint;
    
    if (!this.consensusTracking.has(tokenMint)) {
      this.consensusTracking.set(tokenMint, []);
    }
    
    const purchases = this.consensusTracking.get(tokenMint);
    purchases.push(purchase);
    
    // Clean old entries (30 minutes)
    const cutoff = Date.now() - 30 * 60 * 1000;
    const filtered = purchases.filter(p => p.timestamp.getTime() > cutoff);
    this.consensusTracking.set(tokenMint, filtered);
    
    // Check for consensus (3+ whales)
    if (filtered.length >= 3) {
      this.stats.consensusDetected++;
      this.handleConsensus(tokenMint, filtered);
    }
  }

  private async handleConsensus(tokenMint: string, purchases: any[]): Promise<void> {
    const tierCounts = purchases.reduce((acc, p) => {
      acc[p.tier] = (acc[p.tier] || 0) + 1;
      return acc;
    }, {});

    logger.info(`🐋 CONSENSUS: ${purchases.length} whales bought ${tokenMint.substring(0, 8)} | Tiers: ${JSON.stringify(tierCounts)}`);
    
    await this.sendConsensusAlert(tokenMint, purchases);
    this.consensusTracking.delete(tokenMint);
  }

  private async sendTelegramAlert(purchase: any): Promise<void> {
    logger.info(`📱 TG Alert: ${purchase.walletName} (${purchase.tier}) - $${purchase.amountUsd.toFixed(0)}`);
  }

  private async sendConsensusAlert(tokenMint: string, purchases: any[]): Promise<void> {
    const totalAmount = purchases.reduce((sum, p) => sum + p.amountUsd, 0);
    logger.info(`📱 CONSENSUS ALERT: ${purchases.length} whales, $${totalAmount.toFixed(0)} total on ${tokenMint.substring(0, 8)}`);
  }

  // Performance monitoring
  private logPerformanceStats(): void {
    const uptime = Date.now() - this.stats.lastReset;
    const successRate = (this.stats.successfulRequests / this.stats.totalRequests * 100).toFixed(1);
    
    logger.info(`📊 STATS: Requests: ${this.stats.totalRequests} | Success: ${successRate}% | Cached: ${this.stats.cachedResponses} | Purchases: ${this.stats.purchasesFound} | Consensus: ${this.stats.consensusDetected} | Uptime: ${Math.floor(uptime/60000)}m`);
  }

  // Main execution methods
  private async loadWallets(): Promise<void> {
    try {
      const configPath = path.join(process.cwd(), 'manualWallets.json');
      const configData = fs.readFileSync(configPath, 'utf8');
      const config = JSON.parse(configData);
      
      this.manualWallets = config.manualWallets.filter(w => w.enabled);
      this.categorizeWalletsByPerformance();
      
      logger.info(`✅ Loaded ${this.manualWallets.length} whale wallets in ${this.walletTiers.length} tiers`);
    } catch (error) {
      logger.error('Failed to load wallets:', error);
      this.manualWallets = [];
    }
  }

  public async start(): Promise<void> {
    if (this.isMonitoring) return;

    await this.loadWallets();
    
    if (this.manualWallets.length === 0) {
      logger.error('No wallets configured!');
      return;
    }

    this.isMonitoring = true;
    logger.info(`🚀 SUPER OPTIMIZED monitoring started with tier-based checking`);
    
    // Start performance logging
    setInterval(() => this.logPerformanceStats(), 300000); // Every 5 minutes
    
    // Start monitoring loops for each tier
    this.walletTiers.forEach(tier => {
      this.startTierMonitoring(tier);
    });
  }

  private async startTierMonitoring(tier: WalletTier): Promise<void> {
    const monitorTier = async () => {
      while (this.isMonitoring) {
        try {
          logger.info(`🔍 Checking ${tier.priority} tier: ${tier.wallets.length} wallets`);
          await this.processWalletTierWithSemaphore(tier);
          logger.info(`✅ ${tier.priority} tier complete, next check in ${tier.checkInterval/1000}s`);
        } catch (error) {
          logger.error(`${tier.priority} tier monitoring error:`, error);
        }
        
        await new Promise(resolve => setTimeout(resolve, tier.checkInterval));
      }
    };

    // Start with a small delay to stagger tier starts
    setTimeout(monitorTier, tier.priority === 'HIGH' ? 0 : tier.priority === 'MEDIUM' ? 30000 : 60000);
  }

  public stop(): void {
    this.isMonitoring = false;
    this.logPerformanceStats();
    logger.info('🛑 Super optimized monitoring stopped');
  }

  public getStatus(): any {
    return {
      isMonitoring: this.isMonitoring,
      walletTiers: this.walletTiers.map(t => ({
        priority: t.priority,
        count: t.wallets.length,
        interval: t.checkInterval/1000 + 's'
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

// Export functions
export async function startOptimizedMonitoring(): Promise<void> {
  const monitor = new SuperOptimizedWhaleMonitor();
  
  try {
    await monitor.start();
    
    process.on('SIGINT', () => {
      logger.info('Shutting down super optimized monitor...');
      monitor.stop();
      process.exit(0);
    });
    
  } catch (error) {
    logger.error('Failed to start super optimized monitoring:', error);
    process.exit(1);
  }
}

if (require.main === module) {
  startOptimizedMonitoring();
}