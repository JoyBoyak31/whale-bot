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
exports.OptimizedMarketDataService = exports.OptimizedTelegramBot = exports.OptimizedSolPriceService = exports.QuickNodeStreamsWhaleMonitor = void 0;
exports.startQuickNodeStreamsMonitoring = startQuickNodeStreamsMonitoring;
exports.testQuickNodeStreamsWallet = testQuickNodeStreamsWallet;
exports.showQuickNodeStreamsStats = showQuickNodeStreamsStats;
exports.clearQuickNodeStreamsCaches = clearQuickNodeStreamsCaches;
const dotenv_1 = __importDefault(require("dotenv"));
const logger_1 = require("./utils/logger");
const axios_1 = __importDefault(require("axios"));
const fs = __importStar(require("fs"));
const path = __importStar(require("path"));
const express_1 = __importDefault(require("express"));
const cors_1 = __importDefault(require("cors"));
const helmet_1 = __importDefault(require("helmet"));
dotenv_1.default.config();
class OptimizedSolPriceService {
    constructor() {
        this.currentPrice = 200;
        this.lastPriceUpdate = 0;
        this.priceUpdateInterval = 120000;
        this.isUpdating = false;
        this.PRICE_ENDPOINTS = [
            'https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd',
            'https://api.coinbase.com/v2/exchange-rates?currency=SOL'
        ];
        this.priceAxios = axios_1.default.create({
            timeout: 5000,
            headers: {
                'User-Agent': 'OptimizedWhaleBot/1.0',
                'Accept': 'application/json'
            }
        });
        this.startPriceUpdates();
        this.updateSolPrice();
    }
    startPriceUpdates() {
        setInterval(() => {
            this.updateSolPrice();
        }, this.priceUpdateInterval);
        logger_1.logger.info('🚀⚡ SOL price service started - updating every 2 minutes');
    }
    async updateSolPrice() {
        if (this.isUpdating)
            return;
        this.isUpdating = true;
        const now = Date.now();
        try {
            try {
                const response = await this.priceAxios.get(this.PRICE_ENDPOINTS[0]);
                if (response.data?.solana?.usd) {
                    this.currentPrice = parseFloat(response.data.solana.usd);
                    this.lastPriceUpdate = now;
                    logger_1.logger.info(`🚀💰 SOL Price updated: $${this.currentPrice.toFixed(2)} (CoinGecko)`);
                    this.isUpdating = false;
                    return;
                }
            }
            catch (error) {
                logger_1.logger.warn('⚡ CoinGecko failed, trying Coinbase...');
                await new Promise(resolve => setTimeout(resolve, 500));
            }
            try {
                const response = await this.priceAxios.get(this.PRICE_ENDPOINTS[1]);
                if (response.data?.data?.rates?.USD) {
                    this.currentPrice = 1 / parseFloat(response.data.data.rates.USD);
                    this.lastPriceUpdate = now;
                    logger_1.logger.info(`🚀💰 SOL Price updated: $${this.currentPrice.toFixed(2)} (Coinbase)`);
                    this.isUpdating = false;
                    return;
                }
            }
            catch (error) {
                logger_1.logger.warn('⚡ All price APIs failed, using cached price');
            }
        }
        catch (error) {
            logger_1.logger.error('❌ Critical error updating SOL price:', error);
        }
        this.isUpdating = false;
    }
    getCurrentPrice() {
        const age = Date.now() - this.lastPriceUpdate;
        if (age > 600000) {
            this.updateSolPrice();
        }
        return this.currentPrice;
    }
    getPriceAge() {
        const age = Date.now() - this.lastPriceUpdate;
        const minutes = Math.floor(age / 60000);
        const seconds = Math.floor((age % 60000) / 1000);
        if (minutes === 0)
            return `${seconds}s ago`;
        return `${minutes}m ${seconds}s ago`;
    }
    async forceUpdate() {
        this.isUpdating = false;
        await this.updateSolPrice();
        return this.currentPrice;
    }
}
exports.OptimizedSolPriceService = OptimizedSolPriceService;
class OptimizedTelegramBot {
    constructor() {
        this.messageQueue = [];
        this.isProcessingQueue = false;
        this.rugCheckCache = new Map();
        this.config = this.loadTelegramConfig();
        if (this.config.enabled) {
            logger_1.logger.info('🚀⚡ Telegram Bot initialized for QuickNode Streams');
            this.testConnection();
            this.startMessageQueue();
        }
        else {
            logger_1.logger.info('🚀⚡ Telegram Bot disabled - Configure telegram.json to enable');
        }
    }
    formatNumber(num) {
        if (num >= 1000000000) {
            return (num / 1000000000).toFixed(2) + 'B';
        }
        if (num >= 1000000) {
            return (num / 1000000).toFixed(2) + 'M';
        }
        if (num >= 1000) {
            return (num / 1000).toFixed(2) + 'K';
        }
        return num.toFixed(2);
    }
    shouldFilterTelegramAlert(purchase) {
        if (this.isSOLOrWrappedSOLForTelegram(purchase.tokenMint, purchase.tokenSymbol, purchase.tokenName)) {
            logger_1.logger.info(`🚫 TG Filter: SOL/WSOL - ${purchase.tokenSymbol || purchase.tokenMint.substring(0, 8)}`);
            return true;
        }
        if (purchase.marketData?.marketCap && purchase.marketData.marketCap > 2000000) {
            logger_1.logger.info(`🚫 TG Filter: High MC - ${purchase.tokenSymbol}: $${this.formatNumber(purchase.marketData.marketCap)}`);
            return true;
        }
        return false;
    }
    isSOLOrWrappedSOLForTelegram(tokenMint, tokenSymbol, tokenName) {
        const SOL_MINTS = new Set([
            'So11111111111111111111111111111111111111112',
            '11111111111111111111111111111111'
        ]);
        if (SOL_MINTS.has(tokenMint)) {
            return true;
        }
        if (tokenSymbol) {
            const symbol = tokenSymbol.toUpperCase().trim();
            if (symbol === 'SOL' || symbol === 'WSOL' || symbol === 'WSOLANA') {
                return true;
            }
        }
        if (tokenName) {
            const name = tokenName.toLowerCase().trim();
            if (name.includes('wrapped sol') || name.includes('solana') || name === 'sol') {
                return true;
            }
        }
        return false;
    }
    async checkRugStatusEnhanced(tokenMint) {
        try {
            logger_1.logger.info(`🚀🚨 Enhanced rug check for ${tokenMint.substring(0, 8)}...`);
            try {
                const result = await this.getEnhancedRugCheckSummary(tokenMint);
                if (result) {
                    return result;
                }
            }
            catch (error) {
                logger_1.logger.warn(`🚀🚨 RugCheck failed:`, error.message);
                await new Promise(resolve => setTimeout(resolve, 2000));
            }
            return {
                status: '❓',
                level: 'WARNING',
                reasons: ['Check failed - API unavailable'],
                score: undefined
            };
        }
        catch (error) {
            logger_1.logger.warn(`❌ Enhanced rug check failed for ${tokenMint.substring(0, 8)}:`, error);
            return {
                status: '❓',
                level: 'WARNING',
                reasons: ['Check failed - Network error'],
                score: undefined
            };
        }
    }
    async getEnhancedRugCheckSummary(tokenMint) {
        try {
            await new Promise(resolve => setTimeout(resolve, 2000));
            const response = await axios_1.default.get(`https://api.rugcheck.xyz/v1/tokens/${tokenMint}/report/summary`, {
                timeout: 8000,
                headers: {
                    'Accept': 'application/json',
                    'User-Agent': 'OptimizedWhaleBot/1.0',
                    'Content-Type': 'application/json'
                }
            });
            if (response.data) {
                logger_1.logger.info(`🚀🚨✅ Enhanced RugCheck success for ${tokenMint.substring(0, 8)}`);
                return this.parseEnhancedRugCheckResponse(response.data);
            }
            return {
                status: '❓',
                level: 'WARNING',
                reasons: ['No data available'],
                score: undefined
            };
        }
        catch (error) {
            logger_1.logger.warn(`🚀🚨❌ Enhanced RugCheck failed: ${error.message}`);
            throw error;
        }
    }
    parseEnhancedRugCheckResponse(data) {
        try {
            const risks = data.risks || [];
            const score = data.score;
            const riskLevel = data.riskLevel;
            const criticalRisks = [];
            const warningRisks = [];
            if (risks && Array.isArray(risks)) {
                risks.forEach((risk) => {
                    const riskName = risk.name || '';
                    const riskDescription = risk.description || '';
                    const level = (risk.level || '').toLowerCase();
                    const severity = (risk.severity || '').toLowerCase();
                    let riskText = '';
                    if (riskName.toLowerCase().includes('mint authority')) {
                        riskText = 'Mint authority enabled';
                    }
                    else if (riskName.toLowerCase().includes('freeze authority')) {
                        riskText = 'Freeze authority enabled';
                    }
                    else if (riskName.toLowerCase().includes('top 10 holders')) {
                        riskText = 'Top 10 holders high ownership';
                    }
                    else if (riskName.toLowerCase().includes('single holder')) {
                        riskText = 'Single holder ownership';
                    }
                    else if (riskName.toLowerCase().includes('liquidity')) {
                        if (riskDescription.toLowerCase().includes('low')) {
                            riskText = 'Low liquidity';
                        }
                        else if (riskDescription.toLowerCase().includes('no')) {
                            riskText = 'No liquidity';
                        }
                        else {
                            riskText = 'Liquidity issues';
                        }
                    }
                    else if (riskName.toLowerCase().includes('honeypot')) {
                        riskText = 'Honeypot detected';
                    }
                    else if (riskName.toLowerCase().includes('suspicious')) {
                        riskText = 'Suspicious activity';
                    }
                    else if (riskName.toLowerCase().includes('abandoned')) {
                        riskText = 'Project abandoned';
                    }
                    else if (riskName.toLowerCase().includes('scam')) {
                        riskText = 'Scam indicators';
                    }
                    else if (riskName.toLowerCase().includes('rug')) {
                        riskText = 'Rug pull risk';
                    }
                    else if (riskName.toLowerCase().includes('creator')) {
                        riskText = 'Creator token control';
                    }
                    else if (riskName.toLowerCase().includes('renounced')) {
                        riskText = 'Ownership not renounced';
                    }
                    else if (riskName.toLowerCase().includes('metadata')) {
                        riskText = 'Metadata issues';
                    }
                    else if (riskName.toLowerCase().includes('supply')) {
                        riskText = 'Token supply issues';
                    }
                    else {
                        riskText = riskName || riskDescription.substring(0, 40);
                    }
                    if (riskText) {
                        if (level === 'critical' || level === 'danger' || level === 'high' || severity === 'high' || severity === 'critical') {
                            criticalRisks.push(riskText);
                        }
                        else if (level === 'warning' || level === 'medium' || severity === 'medium') {
                            warningRisks.push(riskText);
                        }
                        else {
                            warningRisks.push(riskText);
                        }
                    }
                });
            }
            let status = '✅';
            let level = 'SAFE';
            let finalReasons = [];
            if (riskLevel) {
                switch (riskLevel.toLowerCase()) {
                    case 'good':
                    case 'safe':
                    case 'low':
                        status = '✅';
                        level = 'SAFE';
                        finalReasons = [];
                        break;
                    case 'medium':
                    case 'warning':
                        status = '⚠️';
                        level = 'WARNING';
                        finalReasons = [...warningRisks, ...criticalRisks];
                        break;
                    case 'high':
                    case 'danger':
                    case 'critical':
                    case 'scam':
                    case 'rug':
                        status = '❌';
                        level = 'DANGER';
                        finalReasons = [...criticalRisks, ...warningRisks];
                        break;
                }
            }
            else if (criticalRisks.length > 0) {
                status = '❌';
                level = 'DANGER';
                finalReasons = [...criticalRisks, ...warningRisks];
            }
            else if (warningRisks.length > 0) {
                status = '⚠️';
                level = 'WARNING';
                finalReasons = warningRisks;
            }
            else if (score !== null && score !== undefined) {
                const numScore = parseFloat(score);
                if (!isNaN(numScore)) {
                    if (numScore >= 80) {
                        status = '❌';
                        level = 'DANGER';
                        finalReasons = [`High risk score: ${numScore}`];
                    }
                    else if (numScore >= 60) {
                        status = '❌';
                        level = 'DANGER';
                        finalReasons = [`High risk score: ${numScore}`];
                    }
                    else if (numScore >= 40) {
                        status = '⚠️';
                        level = 'WARNING';
                        finalReasons = [`Medium risk score: ${numScore}`];
                    }
                    else if (numScore >= 20) {
                        status = '⚠️';
                        level = 'WARNING';
                        finalReasons = [`Low-medium risk score: ${numScore}`];
                    }
                    else {
                        status = '✅';
                        level = 'SAFE';
                        finalReasons = [];
                    }
                }
            }
            if (finalReasons.length > 3) {
                finalReasons = finalReasons.slice(0, 3);
            }
            logger_1.logger.info(`🚨 Enhanced rug check result: ${status} ${level} - ${finalReasons.join(', ')}`);
            return {
                status,
                level,
                reasons: finalReasons,
                score: score ? parseFloat(score) : undefined
            };
        }
        catch (error) {
            logger_1.logger.warn(`❌ Error parsing enhanced RugCheck response:`, error);
            return {
                status: '❓',
                level: 'WARNING',
                reasons: ['Parse error'],
                score: undefined
            };
        }
    }
    async checkRugStatusWithCacheEnhanced(tokenMint) {
        const cached = this.rugCheckCache.get(tokenMint);
        if (cached && cached.expires > Date.now()) {
            logger_1.logger.info(`🚀🚨💾 Using cached enhanced rug check for ${tokenMint.substring(0, 8)}`);
            return {
                status: cached.status === '❓' ? '⚠️' : cached.status,
                level: cached.level || (cached.risk.includes('SAFE') ? 'SAFE' :
                    cached.risk.includes('DANGER') || cached.risk.includes('HIGH') ? 'DANGER' : 'WARNING'),
                reasons: cached.reasons || [cached.risk],
                score: undefined
            };
        }
        const result = await this.checkRugStatusEnhanced(tokenMint);
        this.rugCheckCache.set(tokenMint, {
            status: result.status,
            risk: result.level,
            level: result.level,
            reasons: result.reasons,
            expires: Date.now() + (30 * 60 * 1000),
            checked: new Date()
        });
        logger_1.logger.info(`🚀🚨✅ Fresh enhanced rug check for ${tokenMint.substring(0, 8)}: ${result.status} ${result.level}`);
        return result;
    }
    loadTelegramConfig() {
        try {
            const configPath = path.join(process.cwd(), 'telegram.json');
            if (!fs.existsSync(configPath)) {
                this.createDefaultTelegramConfig();
                return {
                    botToken: '',
                    chatId: '',
                    enabled: false,
                    sendIndividualAlerts: true,
                    sendConsensusAlerts: true,
                    minConsensusWhales: 2
                };
            }
            const configData = fs.readFileSync(configPath, 'utf8');
            const config = JSON.parse(configData);
            logger_1.logger.info(`🚀⚡ Telegram config loaded - Enabled: ${config.enabled}`);
            return config;
        }
        catch (error) {
            logger_1.logger.error('❌ Failed to load telegram config:', error);
            return {
                botToken: '',
                chatId: '',
                enabled: false,
                sendIndividualAlerts: true,
                sendConsensusAlerts: true,
                minConsensusWhales: 2
            };
        }
    }
    createDefaultTelegramConfig() {
        const defaultConfig = {
            botToken: "YOUR_BOT_TOKEN_HERE",
            chatId: "YOUR_CHAT_ID_HERE",
            enabled: false,
            sendIndividualAlerts: true,
            sendConsensusAlerts: true,
            minConsensusWhales: 3,
            setup_instructions: {
                step1: "Create bot with @BotFather on Telegram",
                step2: "Get bot token from @BotFather",
                step3: "Add bot to your group/channel",
                step4: "Get chat ID using @userinfobot or API",
                step5: "Replace YOUR_BOT_TOKEN_HERE and YOUR_CHAT_ID_HERE",
                step6: "Set enabled: true",
                note: "Chat ID format: -1001234567890 (for groups/channels)"
            }
        };
        fs.writeFileSync('telegram.json', JSON.stringify(defaultConfig, null, 2));
        logger_1.logger.info('🚀📱 Created telegram.json - Please configure your bot token and chat ID');
    }
    async testConnection() {
        if (!this.config.enabled || !this.config.botToken) {
            return;
        }
        try {
            logger_1.logger.info('🚀⚡ Testing Telegram connection for QuickNode Streams...');
            const response = await axios_1.default.get(`https://api.telegram.org/bot${this.config.botToken}/getMe`, {
                timeout: 5000,
                headers: { 'Content-Type': 'application/json' }
            });
            if (response.data.ok) {
                logger_1.logger.info(`🚀⚡ Telegram connected: @${response.data.result.username}`);
                await this.sendMessage('⚡ QuickNode Streams Whale Bot connected!\n🐋 Ready for real-time whale alerts');
            }
        }
        catch (error) {
            logger_1.logger.error('❌ Telegram connection failed - continuing without alerts');
        }
    }
    startMessageQueue() {
        setInterval(() => { this.processMessageQueue(); }, 1000);
    }
    async processMessageQueue() {
        if (this.isProcessingQueue || this.messageQueue.length === 0) {
            return;
        }
        this.isProcessingQueue = true;
        try {
            this.messageQueue.sort((a, b) => b.priority - a.priority);
            const message = this.messageQueue.shift();
            if (message) {
                await this.sendMessageImmediate(message.message);
                await new Promise(resolve => setTimeout(resolve, 2000));
            }
        }
        catch (error) {
            logger_1.logger.warn('❌ Message queue processing failed:', error);
        }
        this.isProcessingQueue = false;
    }
    async sendMessageImmediate(text, parseMode = 'HTML') {
        if (!this.config.enabled || !this.config.botToken || !this.config.chatId) {
            return false;
        }
        try {
            const response = await axios_1.default.post(`https://api.telegram.org/bot${this.config.botToken}/sendMessage`, {
                chat_id: this.config.chatId,
                text: text,
                parse_mode: parseMode,
                disable_web_page_preview: true
            }, {
                timeout: 5000,
                headers: { 'Content-Type': 'application/json' }
            });
            if (response.data.ok) {
                logger_1.logger.info('🚀📱⚡ Telegram message sent (QuickNode Streams)');
                return true;
            }
            return false;
        }
        catch (error) {
            logger_1.logger.warn('❌ Telegram send failed');
            return false;
        }
    }
    async sendMessage(text) {
        return this.sendMessageImmediate(text);
    }
    queueMessage(message, priority = 1) {
        this.messageQueue.push({ message, priority });
        if (priority >= 10) {
            setTimeout(() => this.processMessageQueue(), 500);
        }
    }
    getBotStatus() {
        return {
            enabled: this.config.enabled,
            configured: !!(this.config.botToken && this.config.chatId)
        };
    }
    async sendOptimizedIndividualAlert(purchase, solPrice, winRate) {
        if (!this.config.enabled || !this.config.sendIndividualAlerts) {
            return;
        }
        if (this.shouldFilterTelegramAlert(purchase)) {
            logger_1.logger.info(`🚫 Telegram alert filtered for: ${purchase.tokenSymbol || purchase.tokenMint.substring(0, 8)}`);
            return;
        }
        const walletLabel = purchase.walletName || `#${purchase.walletAddress.substring(0, 3)}`;
        const md = purchase.marketData;
        let marketInfo = '';
        if (md?.marketCap) {
            marketInfo = `MC: $${this.formatNumber(md.marketCap)}`;
        }
        if (md?.liquidity) {
            marketInfo += ` | Liq: $${this.formatNumber(md.liquidity)}`;
        }
        let rugCheckInfo = '';
        try {
            const rugCheck = await this.checkRugStatusWithCacheEnhanced(purchase.tokenMint);
            if (rugCheck.level === 'SAFE') {
                rugCheckInfo = `🚨 <b>Rug Check:</b> ${rugCheck.status} ${rugCheck.level}`;
            }
            else {
                const reasons = rugCheck.reasons.slice(0, 2);
                if (reasons.length > 0) {
                    rugCheckInfo = `🚨 <b>Rug Check:</b> ${rugCheck.status} ${rugCheck.level} - ${reasons.join(', ')}`;
                }
                else {
                    rugCheckInfo = `🚨 <b>Rug Check:</b> ${rugCheck.status} ${rugCheck.level}`;
                }
            }
        }
        catch (error) {
            rugCheckInfo = `🚨 <b>Rug Check:</b> ❓ CHECKING...`;
        }
        const actionLinks = `🔗 <a href="https://dexscreener.com/solana/${purchase.tokenMint}">Dexscreener</a> | <a href="https://rugcheck.xyz/tokens/${purchase.tokenMint}">RugCheck</a> | <a href="https://www.dextools.io/app/en/solana/pair-explorer/${purchase.tokenMint}">Dextools</a>`;
        const whaleWalletLink = `\n🔗 <b>Whale:</b> <a href="https://solscan.io/account/${purchase.walletAddress}">${walletLabel}</a>`;
        const message = `
🚨 <b>REAL-TIME WHALE ALERT</b> 🚨
⚡ <i>Powered by QuickNode Streams</i>

🐋 <b>Whale:</b> ${walletLabel} | <b>Win Rate:</b> ${winRate}
🪙 <b>Token:</b> ${purchase.tokenName || purchase.tokenSymbol || 'Unknown'}
💰 <b>Bought:</b> ${purchase.amountSol.toFixed(2)} SOL (~$${purchase.amountUsd.toFixed(0)})

📊 <b>Market:</b> ${marketInfo || 'Loading...'}

${rugCheckInfo}${whaleWalletLink}

${actionLinks}
`.trim();
        this.queueMessage(message, 15);
    }
    async sendOptimizedConsensusAlert(consensus, solPrice, manualWallets, validationInfo) {
        if (!this.config.enabled || !this.config.sendConsensusAlerts) {
            return;
        }
        if (this.isSOLOrWrappedSOLForTelegram(consensus.tokenMint, consensus.tokenSymbol)) {
            logger_1.logger.info(`🚫 Telegram consensus filtered for SOL/WSOL`);
            return;
        }
        if (consensus.marketData?.marketCap && consensus.marketData.marketCap > 2000000) {
            logger_1.logger.info(`🚫 Telegram consensus filtered for high MC: $${this.formatNumber(consensus.marketData.marketCap)}`);
            return;
        }
        if (consensus.totalWhales < this.config.minConsensusWhales) {
            return;
        }
        const md = consensus.marketData;
        let marketInfo = '';
        if (md?.marketCap) {
            marketInfo = `MC: $${this.formatNumber(md.marketCap)}`;
        }
        if (md?.liquidity) {
            marketInfo += ` | Liq: $${this.formatNumber(md.liquidity)}`;
        }
        let rugCheckInfo = '';
        try {
            const rugCheck = await this.checkRugStatusEnhanced(consensus.tokenMint);
            if (rugCheck.level === 'SAFE') {
                rugCheckInfo = `🚨 <b>Rug Check:</b> ${rugCheck.status} ${rugCheck.level}`;
            }
            else {
                const reasons = rugCheck.reasons.slice(0, 3);
                if (reasons.length > 0) {
                    rugCheckInfo = `🚨 <b>Rug Check:</b> ${rugCheck.status} ${rugCheck.level} - ${reasons.join(', ')}`;
                }
                else {
                    rugCheckInfo = `🚨 <b>Rug Check:</b> ${rugCheck.status} ${rugCheck.level}`;
                }
            }
        }
        catch (error) {
            rugCheckInfo = `🚨 <b>Rug Check:</b> ❓ CHECKING...`;
        }
        let validationInfo_text = '';
        if (validationInfo && validationInfo.removedWallets.length > 0) {
            validationInfo_text = `\n🔍 <b>Validated:</b> ${validationInfo.originalCount} detected → ${consensus.totalWhales} real buyers (${validationInfo.removedWallets.length} transfers removed)`;
        }
        const actionLinks = `🔗 <a href="https://dexscreener.com/solana/${consensus.tokenMint}">Dexscreener</a> | <a href="https://rugcheck.xyz/tokens/${consensus.tokenMint}">RugCheck</a> | <a href="https://www.dextools.io/app/en/solana/pair-explorer/${consensus.tokenMint}">Dextools</a>`;
        let whaleList = '';
        consensus.whales.forEach((whale, index) => {
            const walletLabel = whale.walletName || `#${whale.walletAddress.substring(0, 3)}`;
            const manualWallet = manualWallets.find(w => w.address === whale.walletAddress);
            const winRate = manualWallet?.winrate || 'N/A';
            whaleList += `${index + 1}. 🐋 <b>${walletLabel}</b> - $${whale.amountUsd.toFixed(0)} | 🏆 ${winRate}\n`;
        });
        let avgWinRateInfo = '';
        const validWinRates = consensus.whales
            .map(whale => {
            const manualWallet = manualWallets.find(w => w.address === whale.walletAddress);
            const winRate = manualWallet?.winrate;
            return winRate?.includes('%') ? parseFloat(winRate.replace('%', '')) : null;
        })
            .filter(rate => rate !== null);
        if (validWinRates.length > 0) {
            const avgWinRate = validWinRates.reduce((sum, rate) => sum + rate, 0) / validWinRates.length;
            const qualityEmoji = avgWinRate >= 75 ? '🏆' : avgWinRate >= 65 ? '🥇' : avgWinRate >= 50 ? '🥈' : '🥉';
            avgWinRateInfo = `\n🏆 <b>Quality:</b> ${qualityEmoji} ${avgWinRate.toFixed(1)}% avg (${validWinRates.length}/${consensus.totalWhales} whales)`;
        }
        let whaleWalletLinks = '\n🔗 <b>Whale Wallets:</b>\n';
        consensus.whales.forEach((whale, index) => {
            const whaleNumber = index + 1;
            const walletLabel = whale.walletName || `Whale #${whale.walletAddress.substring(0, 3)}`;
            const solscanUrl = `https://solscan.io/account/${whale.walletAddress}`;
            whaleWalletLinks += `<a href="${solscanUrl}">${whaleNumber}. ${walletLabel}</a>\n`;
        });
        const message = `
🐋 <b>REAL-TIME WHALE CONSENSUS!</b> 🚨
⚡ <i>Powered by QuickNode Streams</i>
<b>${consensus.totalWhales} REAL WHALE BUYERS DETECTED</b>

🪙 <b>Token:</b> ${consensus.tokenName} (${consensus.tokenSymbol})
💰 <b>Total:</b> ${consensus.totalAmountSol.toFixed(2)} SOL (~$${consensus.totalAmountUsd.toFixed(0)}) | <b>Avg:</b> $${(consensus.totalAmountUsd / consensus.totalWhales).toFixed(0)}

📊 <b>Market:</b> ${marketInfo || 'Loading...'}

${rugCheckInfo}${validationInfo_text}${avgWinRateInfo}

🐋 <b>Whales:</b>
${whaleList}${whaleWalletLinks}

${actionLinks}
`.trim();
        this.queueMessage(message, 25);
    }
    async sendTestMessage() {
        if (!this.config.enabled) {
            logger_1.logger.warn('🚀⚡ Telegram bot disabled');
            return;
        }
        const testMessage = `
🧪 <b>QUICKNODE STREAMS BOT TEST</b> 🚀⚡

✅ Bot working with QuickNode Streams!
📱 Connected to group
💰 SOL price: 2 minute intervals
📊 Market Cap data: ENABLED (30min cache)
🚨 Rug Check: ENHANCED with detailed reasons (30min cache)
🏆 Whale Quality Analysis: ENABLED
🔗 Whale Wallet Links: ENABLED
🔍 Transfer Validation: ENABLED
⚡ Real-time Processing: QuickNode Streams

🚀 <b>MAJOR IMPROVEMENTS:</b>
📡 Real-time transaction detection (no polling!)
💰 MASSIVE RPC cost savings (99%+ reduction)
⚡ Instant alerts (no 90s delay)
🎯 Same validation and consensus logic
🚨 Enhanced rug check with detailed reasons

<i>Test message from QuickNode Streams Whale Bot</i>
`.trim();
        this.queueMessage(testMessage, 5);
    }
    clearRugCheckCache() {
        this.rugCheckCache.clear();
        logger_1.logger.info('🚀🚨🧹 Enhanced rug check cache cleared');
    }
    getRugCheckCacheStats() {
        return {
            size: this.rugCheckCache.size,
            entries: Array.from(this.rugCheckCache.keys())
        };
    }
}
exports.OptimizedTelegramBot = OptimizedTelegramBot;
class OptimizedMarketDataService {
    constructor() {
        this.marketCapCache = new Map();
        this.tokenInfoCache = new Map();
        this.marketAxios = axios_1.default.create({
            timeout: 8000,
            headers: {
                'Accept': 'application/json',
                'User-Agent': 'QuickNodeStreamsWhaleBot/1.0'
            }
        });
        logger_1.logger.info('🚀📊 Market Data Service initialized for QuickNode Streams');
    }
    async getOptimizedTokenMarketData(tokenMint) {
        const cached = this.marketCapCache.get(tokenMint);
        if (cached && cached.expires > Date.now()) {
            return cached.data;
        }
        logger_1.logger.info(`🚀📊 Fetching market data for ${tokenMint.substring(0, 8)}... (30min cache)`);
        try {
            await new Promise(resolve => setTimeout(resolve, 2000));
            const marketData = await this.getMarketDataFromDexScreener(tokenMint);
            if (marketData && (marketData.marketCap || marketData.price)) {
                logger_1.logger.info(`✅🚀📊 Market data from DexScreener: MC: ${marketData.marketCap ? '$' + this.formatNumber(marketData.marketCap) : 'N/A'}`);
                this.marketCapCache.set(tokenMint, {
                    data: marketData,
                    expires: Date.now() + (30 * 60 * 1000)
                });
                return marketData;
            }
        }
        catch (error) {
            logger_1.logger.warn(`❌ DexScreener market data failed:`, error);
        }
        logger_1.logger.warn(`❌🚀📊 No market data found for ${tokenMint.substring(0, 8)}...`);
        return null;
    }
    async getMarketDataFromDexScreener(tokenMint) {
        try {
            const response = await this.marketAxios.get(`https://api.dexscreener.com/latest/dex/tokens/${tokenMint}`);
            if (response.data?.pairs && response.data.pairs.length > 0) {
                const bestPair = response.data.pairs.sort((a, b) => {
                    const aLiq = parseFloat(a.liquidity?.usd || '0');
                    const bLiq = parseFloat(b.liquidity?.usd || '0');
                    return bLiq - aLiq;
                })[0];
                if (bestPair) {
                    return {
                        marketCap: parseFloat(bestPair.marketCap || '0') || undefined,
                        price: parseFloat(bestPair.priceUsd || '0') || undefined,
                        volume24h: parseFloat(bestPair.volume?.h24 || '0') || undefined,
                        priceChange24h: parseFloat(bestPair.priceChange?.h24 || '0') || undefined,
                        liquidity: parseFloat(bestPair.liquidity?.usd || '0') || undefined,
                        source: 'DexScreener'
                    };
                }
            }
            return null;
        }
        catch (error) {
            return null;
        }
    }
    async getOptimizedTokenInfo(tokenMint) {
        const cached = this.tokenInfoCache.get(tokenMint);
        if (cached && cached.expires > Date.now()) {
            return { symbol: cached.symbol, name: cached.name };
        }
        logger_1.logger.info(`🚀🔍 Fast token info for: ${tokenMint}`);
        try {
            await new Promise(resolve => setTimeout(resolve, 2000));
            const response = await this.marketAxios.get(`https://api.dexscreener.com/latest/dex/tokens/${tokenMint}`);
            if (response.data?.pairs && response.data.pairs.length > 0) {
                const pair = response.data.pairs[0];
                if (pair.baseToken && pair.baseToken.symbol) {
                    const tokenInfo = {
                        symbol: pair.baseToken.symbol,
                        name: pair.baseToken.name || pair.baseToken.symbol,
                        expires: Date.now() + (15 * 60 * 1000)
                    };
                    logger_1.logger.info(`✅🚀 DexScreener success: ${tokenInfo.name} (${tokenInfo.symbol})`);
                    this.tokenInfoCache.set(tokenMint, tokenInfo);
                    return { symbol: tokenInfo.symbol, name: tokenInfo.name };
                }
            }
            const fallback = {
                symbol: tokenMint.substring(0, 8),
                name: `Token ${tokenMint.substring(0, 8)}`,
                expires: Date.now() + (10 * 60 * 1000)
            };
            logger_1.logger.info(`❌🚀 Using fallback for ${tokenMint}: ${fallback.name}`);
            this.tokenInfoCache.set(tokenMint, fallback);
            return { symbol: fallback.symbol, name: fallback.name };
        }
        catch (error) {
            logger_1.logger.info(`❌🚀 Token info error for ${tokenMint}:`, error);
            const fallback = {
                symbol: tokenMint.substring(0, 8),
                name: `Token ${tokenMint.substring(0, 8)}`,
                expires: Date.now() + (30 * 60 * 1000)
            };
            this.tokenInfoCache.set(tokenMint, fallback);
            return { symbol: fallback.symbol, name: fallback.name };
        }
    }
    formatNumber(num) {
        if (num >= 1000000000) {
            return (num / 1000000000).toFixed(2) + 'B';
        }
        if (num >= 1000000) {
            return (num / 1000000).toFixed(2) + 'M';
        }
        if (num >= 1000) {
            return (num / 1000).toFixed(2) + 'K';
        }
        return num.toFixed(2);
    }
    shouldFilterByMarketCap(marketData, tokenSymbol) {
        if (!marketData || !marketData.marketCap) {
            logger_1.logger.info(`💎 No market cap data for ${tokenSymbol || 'unknown'} - allowing alert`);
            return { shouldFilter: false, reason: 'No market cap data available' };
        }
        const marketCap = marketData.marketCap;
        if (marketCap > 2000000) {
            logger_1.logger.info(`💎 Filtering ${tokenSymbol || 'token'}: Market cap $${this.formatNumber(marketCap)} > $2M`);
            return {
                shouldFilter: true,
                reason: `Market cap too high: $${this.formatNumber(marketCap)}`
            };
        }
        logger_1.logger.info(`💎✅ ${tokenSymbol || 'token'} market cap $${this.formatNumber(marketCap)} is within range (0-2M)`);
        return { shouldFilter: false, reason: '' };
    }
    clearMarketDataForToken(tokenMint) {
        const deleted = this.marketCapCache.delete(tokenMint);
        if (deleted) {
            logger_1.logger.info(`🧹 Cleared market data cache for token ${tokenMint.substring(0, 8)} to force fresh fetch`);
        }
    }
    clearMarketCache() {
        this.marketCapCache.clear();
        logger_1.logger.info('🚀📊🧹 Market cap cache cleared');
    }
    clearTokenInfoCache() {
        this.tokenInfoCache.clear();
        logger_1.logger.info('🚀🔍🧹 Token info cache cleared');
    }
    getOptimizedStats() {
        return {
            marketCacheSize: this.marketCapCache.size,
            tokenInfoCacheSize: this.tokenInfoCache.size
        };
    }
}
exports.OptimizedMarketDataService = OptimizedMarketDataService;
class QuickNodeStreamsWhaleMonitor {
    constructor() {
        this.isMonitoring = false;
        this.manualWallets = [];
        this.MIN_PURCHASE_USD = 50;
        this.MIN_WHALES_FOR_CONSENSUS = 2;
        this.MANUAL_WALLETS_FILE = 'manualWallets.json';
        this.recentWhalePurchases = new Map();
        this.consensusTimeWindow = 30 * 60 * 1000;
        this.alertedConsensus = new Set();
        this.tokenWalletIgnoreList = new Map();
        this.MAX_MARKET_CAP_FOR_ALERTS = 2000000;
        this.MIN_MARKET_CAP_FOR_ALERTS = 0;
        this.enableMarketCapFiltering = true;
        this.enableTokenFiltering = true;
        this.IGNORED_TOKENS = new Set([
            'So11111111111111111111111111111111111111112',
            '11111111111111111111111111111111',
            'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v',
            'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB',
            '7vfCXTUXx5WJV5JADk17DUJ4ksgau7utNKj4b963voxs',
            '9n4nbM75f5Ui33ZbPYXn59EwSgE8CGsHtAeTH5YFeJ9E',
        ]);
        this.IGNORED_SYMBOLS = new Set([
            'SOL', 'WSOL', 'WSOLANA', 'USDC', 'USDT', 'BUSD', 'DAI',
            'WETH', 'WBTC', 'ETH', 'BTC', 'SHDW', 'MNGO', 'SRM', 'RAY', 'ORCA'
        ]);
        this.webhookPort = 3000;
        this.setupQuickNodeStreamsMode();
        this.solPriceService = new OptimizedSolPriceService();
        this.telegramBot = new OptimizedTelegramBot();
        this.marketDataService = new OptimizedMarketDataService();
        this.app = (0, express_1.default)();
        this.setupExpressApp();
        logger_1.logger.info('🚀⚡ QuickNode Streams Whale Monitor initialized!');
    }
    setupQuickNodeStreamsMode() {
        logger_1.logger.info('🚀⚡💰 QUICKNODE STREAMS MODE ACTIVATED!');
    }
    setupExpressApp() {
        this.app.use((0, helmet_1.default)());
        this.app.use((0, cors_1.default)());
        this.app.use(express_1.default.json({ limit: '10mb' }));
        this.app.use(express_1.default.urlencoded({ extended: true }));
        this.app.get('/health', (req, res) => {
            res.json({
                status: 'healthy',
                timestamp: new Date().toISOString(),
                mode: 'QuickNode Streams',
                whaleWallets: this.manualWallets.length,
                isMonitoring: this.isMonitoring
            });
        });
        this.app.post('/webhook/quicknode', async (req, res) => {
            try {
                const payload = req.body;
                logger_1.logger.info(`🚀📡 Received QuickNode webhook: ${payload.data.length} events`);
                await this.processQuickNodeWebhook(payload);
                res.status(200).json({ success: true, processed: payload.data.length });
            }
            catch (error) {
                logger_1.logger.error('❌ Error processing QuickNode webhook:', error);
                res.status(500).json({ error: 'Internal server error' });
            }
        });
        this.app.get('/status', (req, res) => {
            const stats = this.getStreamsStats();
            res.json({
                mode: 'QuickNode Streams',
                isMonitoring: this.isMonitoring,
                solPrice: this.solPriceService.getCurrentPrice(),
                telegramEnabled: this.telegramBot.getBotStatus().enabled,
                ...stats
            });
        });
        logger_1.logger.info('🚀📡 Express app configured for QuickNode Streams');
    }
    async processQuickNodeWebhook(payload) {
        const currentSolPrice = this.solPriceService.getCurrentPrice();
        logger_1.logger.info(`🚀📡 Processing ${payload.data.length} stream events with SOL: $${currentSolPrice.toFixed(2)}`);
        for (const event of payload.data) {
            try {
                const walletAddress = event.account;
                const manualWallet = this.manualWallets.find(w => w.address === walletAddress);
                if (!manualWallet) {
                    logger_1.logger.info(`🚫 Ignoring non-whale wallet: ${walletAddress.substring(0, 8)}`);
                    continue;
                }
                logger_1.logger.info(`🐋 Processing whale transaction: ${manualWallet.name}`);
                if (event.transactionData) {
                    const purchase = await this.parseStreamTransaction(event.transactionData, walletAddress, event.signature, manualWallet.name, currentSolPrice);
                    if (purchase && purchase.amountUsd >= this.MIN_PURCHASE_USD) {
                        const filterResult = this.shouldFilterOutToken(purchase);
                        if (!filterResult.shouldFilter) {
                            this.showRealTimePurchaseAlert(purchase, currentSolPrice);
                            this.addPurchaseToConsensusTracking(purchase);
                            const winRate = manualWallet.winrate || 'N/A';
                            await this.telegramBot.sendOptimizedIndividualAlert(purchase, currentSolPrice, winRate);
                        }
                        else {
                            logger_1.logger.info(`🚫 FILTERED: ${purchase.tokenSymbol} - ${filterResult.reason}`);
                        }
                    }
                }
            }
            catch (error) {
                logger_1.logger.warn(`❌ Error processing stream event:`, error);
                continue;
            }
        }
        await this.analyzeStreamsConsensusWithValidation(currentSolPrice);
    }
    async parseStreamTransaction(transactionData, walletAddress, signature, walletName, currentSolPrice) {
        try {
            const transaction = transactionData.transaction;
            const meta = transactionData.meta;
            if (!meta || meta.err) {
                return null;
            }
            const preTokenBalances = meta.preTokenBalances || [];
            const postTokenBalances = meta.postTokenBalances || [];
            for (const postBalance of postTokenBalances) {
                if (postBalance.owner === walletAddress) {
                    const preBalance = preTokenBalances.find((pre) => pre.accountIndex === postBalance.accountIndex);
                    const preAmount = preBalance ? parseFloat(preBalance.uiTokenAmount.uiAmountString || '0') : 0;
                    const postAmount = parseFloat(postBalance.uiTokenAmount.uiAmountString || '0');
                    if (postAmount > preAmount) {
                        const tokenMint = postBalance.mint;
                        const solSpent = this.calculateSolSpentFromMeta(meta, walletAddress, transaction.message.accountKeys);
                        if (solSpent > 0) {
                            const usdAmount = solSpent * currentSolPrice;
                            logger_1.logger.info(`🚀🔍💰 Getting token info + market data for stream: ${tokenMint}`);
                            const [tokenInfo, marketData] = await Promise.all([
                                this.marketDataService.getOptimizedTokenInfo(tokenMint),
                                this.marketDataService.getOptimizedTokenMarketData(tokenMint)
                            ]);
                            if (this.isSOLOrWrappedSOL(tokenMint, tokenInfo?.symbol)) {
                                logger_1.logger.info(`🚫 Skipping SOL/Wrapped SOL: ${tokenInfo?.symbol || tokenMint.substring(0, 8)}`);
                                return null;
                            }
                            const streamPurchase = {
                                walletAddress,
                                walletName,
                                tokenMint,
                                tokenSymbol: tokenInfo?.symbol || 'UNKNOWN',
                                tokenName: tokenInfo?.name || 'Unknown Token',
                                amountSol: solSpent,
                                amountUsd: usdAmount,
                                signature,
                                timestamp: new Date(),
                                transactionType: 'TOKEN_PURCHASE',
                                marketData
                            };
                            logger_1.logger.info(`✅🚀💰 Stream purchase created: ${streamPurchase.tokenName}`);
                            if (marketData?.marketCap) {
                                logger_1.logger.info(`   📊 Market Cap: ${this.formatNumber(marketData.marketCap)}`);
                            }
                            return streamPurchase;
                        }
                    }
                }
            }
            return null;
        }
        catch (error) {
            logger_1.logger.error('❌🚀💰 Error parsing stream transaction:', error);
            return null;
        }
    }
    calculateSolSpentFromMeta(meta, walletAddress, accountKeys) {
        try {
            const walletIndex = accountKeys.indexOf(walletAddress);
            if (walletIndex === -1)
                return 0;
            const preBalance = meta.preBalances[walletIndex] || 0;
            const postBalance = meta.postBalances[walletIndex] || 0;
            const balanceChange = preBalance - postBalance;
            const solSpent = balanceChange / 1000000000;
            return Math.max(0, solSpent);
        }
        catch (error) {
            return 0;
        }
    }
    formatNumber(num) {
        if (num >= 1000000000) {
            return (num / 1000000000).toFixed(2) + 'B';
        }
        if (num >= 1000000) {
            return (num / 1000000).toFixed(2) + 'M';
        }
        if (num >= 1000) {
            return (num / 1000).toFixed(2) + 'K';
        }
        return num.toFixed(2);
    }
    async showRealTimePurchaseAlert(purchase, currentSolPrice) {
        const manualWallet = this.manualWallets.find(w => w.address === purchase.walletAddress);
        const walletWinRate = manualWallet?.winrate || 'N/A';
        console.log('\n' + '🚀⚡💰📡'.repeat(20));
        console.log('🚀⚡💰📡 REAL-TIME WHALE PURCHASE! 📡💰⚡🚀');
        console.log('🚀⚡💰📡'.repeat(20));
        console.log(`🐋 WHALE: ${purchase.walletName || purchase.walletAddress.substring(0, 8) + '...'}`);
        console.log(`🏆 WIN RATE: ${walletWinRate}`);
        console.log('─'.repeat(50));
        console.log(`🪙 TOKEN: ${purchase.tokenName || 'Loading...'}`);
        console.log(`🏷️ SYMBOL: ${purchase.tokenSymbol || 'Loading...'}`);
        console.log(`💰 AMOUNT: ${purchase.amountSol.toFixed(4)} SOL (~$${purchase.amountUsd.toFixed(2)})`);
        console.log(`📊 SOL PRICE: $${currentSolPrice.toFixed(2)}`);
        console.log(`🕐 TIME: ${purchase.timestamp.toLocaleString()}`);
        console.log(`⚡ SOURCE: QuickNode Streams (REAL-TIME!)`);
        console.log('─'.repeat(50));
        if (purchase.marketData) {
            const md = purchase.marketData;
            console.log('📊 MARKET DATA:');
            if (md.marketCap) {
                console.log(`   💎 Market Cap: $${this.formatNumber(md.marketCap)}`);
                let qualityIndicator = '';
                if (md.marketCap >= 1000000)
                    qualityIndicator = '🟢 GOOD SIZE';
                else if (md.marketCap >= 100000)
                    qualityIndicator = '🟡 MEDIUM';
                else if (md.marketCap >= 10000)
                    qualityIndicator = '🟠 SMALL';
                else
                    qualityIndicator = '🔴 VERY SMALL';
                console.log(`   📈 Quality: ${qualityIndicator}`);
            }
            if (md.liquidity) {
                console.log(`   💧 Liquidity: $${this.formatNumber(md.liquidity)}`);
            }
            if (md.volume24h) {
                console.log(`   📊 24h Volume: $${this.formatNumber(md.volume24h)}`);
            }
            console.log(`   📊 Source: ${md.source}`);
        }
        else {
            console.log('📊 MARKET DATA: Loading...');
        }
        console.log('─'.repeat(50));
        console.log('🚀 ACTION LINKS:');
        console.log(`   📊 TX: https://solscan.io/tx/${purchase.signature}`);
        console.log(`   🪙 Token: https://solscan.io/token/${purchase.tokenMint}`);
        console.log(`   📈 Dexscreener: https://dexscreener.com/solana/${purchase.tokenMint}`);
        console.log(`   🚨 RugCheck: https://rugcheck.xyz/tokens/${purchase.tokenMint}`);
        console.log(`   🐋 Whale Wallet: https://solscan.io/account/${purchase.walletAddress}`);
        console.log('─'.repeat(50));
        console.log(`🚀⚡💰📡 REAL-TIME ALERT SENT!`);
        console.log('🚀⚡💰📡'.repeat(20) + '\n');
    }
    addPurchaseToConsensusTracking(purchase) {
        const currentTime = Date.now();
        const tokenMint = purchase.tokenMint;
        if (!this.recentWhalePurchases.has(tokenMint)) {
            this.recentWhalePurchases.set(tokenMint, []);
        }
        const tokenPurchases = this.recentWhalePurchases.get(tokenMint);
        tokenPurchases.push(purchase);
        const filteredPurchases = tokenPurchases.filter(p => (currentTime - p.timestamp.getTime()) <= this.consensusTimeWindow);
        this.recentWhalePurchases.set(tokenMint, filteredPurchases);
        logger_1.logger.info(`🚀📊 Added purchase to consensus tracking: ${purchase.tokenSymbol} (${filteredPurchases.length} total)`);
    }
    async analyzeStreamsConsensusWithValidation(currentSolPrice) {
        const currentTime = Date.now();
        const consensusTokens = [];
        logger_1.logger.info('🚀⚡🐋💰📡 Analyzing real-time whale consensus...');
        for (const [tokenMint, purchases] of this.recentWhalePurchases.entries()) {
            const recentPurchases = purchases.filter(p => (currentTime - p.timestamp.getTime()) <= this.consensusTimeWindow);
            const uniqueWhales = new Map();
            recentPurchases.forEach(purchase => {
                if (!uniqueWhales.has(purchase.walletAddress)) {
                    const updatedPurchase = {
                        ...purchase,
                        amountUsd: purchase.amountSol * currentSolPrice
                    };
                    uniqueWhales.set(purchase.walletAddress, updatedPurchase);
                }
            });
            const uniquePurchases = Array.from(uniqueWhales.values());
            if (uniquePurchases.length >= this.MIN_WHALES_FOR_CONSENSUS) {
                const firstPurchase = uniquePurchases[0];
                if (this.isSOLOrWrappedSOL(tokenMint, firstPurchase.tokenSymbol)) {
                    continue;
                }
                logger_1.logger.info(`🚀⚡📊 Getting fresh market data for ${uniquePurchases.length} whale consensus...`);
                await new Promise(resolve => setTimeout(resolve, 2000));
                const tokenInfo = await this.marketDataService.getOptimizedTokenInfo(tokenMint);
                this.marketDataService.clearMarketDataForToken(tokenMint);
                const freshMarketData = await this.marketDataService.getOptimizedTokenMarketData(tokenMint);
                if (freshMarketData?.marketCap) {
                    logger_1.logger.info(`✅ Fresh market cap for streams consensus: $${this.formatNumber(freshMarketData.marketCap)} (${tokenInfo?.symbol})`);
                }
                const updatedPurchases = uniquePurchases.map(p => ({
                    ...p,
                    marketData: freshMarketData
                }));
                const totalAmountSol = updatedPurchases.reduce((sum, p) => sum + p.amountSol, 0);
                const totalAmountUsd = updatedPurchases.reduce((sum, p) => sum + p.amountUsd, 0);
                const timestamps = updatedPurchases.map(p => p.timestamp.getTime());
                const firstPurchaseTime = new Date(Math.min(...timestamps));
                const lastPurchaseTime = new Date(Math.max(...timestamps));
                const consensusStrength = updatedPurchases.length * 100 + totalAmountUsd;
                const preliminaryConsensus = {
                    tokenMint,
                    tokenSymbol: tokenInfo?.symbol || 'UNKNOWN',
                    tokenName: tokenInfo?.name || 'Unknown Token',
                    whales: updatedPurchases,
                    totalWhales: updatedPurchases.length,
                    totalAmountSol,
                    totalAmountUsd,
                    firstPurchaseTime,
                    lastPurchaseTime,
                    consensusStrength,
                    marketData: freshMarketData,
                    marketCapRisk: freshMarketData ? this.calculateMarketCapRisk(freshMarketData) : 'UNKNOWN',
                    liquidityRisk: freshMarketData ? this.calculateLiquidityRisk(freshMarketData) : 'UNKNOWN',
                    overallRiskScore: this.calculateOverallRiskScore(freshMarketData, updatedPurchases.length)
                };
                logger_1.logger.info(`🔍 Validating streams consensus for ${preliminaryConsensus.tokenSymbol}...`);
                const validationResult = await this.validateAndCleanConsensus(preliminaryConsensus, tokenMint);
                if (validationResult.isValid && validationResult.cleanedConsensus) {
                    validationResult.cleanedConsensus.marketData = freshMarketData;
                    validationResult.cleanedConsensus.marketCapRisk = freshMarketData ? this.calculateMarketCapRisk(freshMarketData) : 'UNKNOWN';
                    validationResult.cleanedConsensus.liquidityRisk = freshMarketData ? this.calculateLiquidityRisk(freshMarketData) : 'UNKNOWN';
                    validationResult.cleanedConsensus.overallRiskScore = this.calculateOverallRiskScore(freshMarketData, validationResult.cleanedConsensus.totalWhales);
                    if (validationResult.removedWallets.length > 0) {
                        console.log(`\n🔍 STREAMS CONSENSUS VALIDATION:`);
                        console.log(`   Token: ${preliminaryConsensus.tokenSymbol}`);
                        console.log(`   Original Whales: ${preliminaryConsensus.totalWhales}`);
                        console.log(`   Valid Whales: ${validationResult.cleanedConsensus.totalWhales}`);
                        console.log(`   Removed (Transfers): ${validationResult.removedWallets.length}`);
                        console.log(`   ✅ Proceeding with real-time consensus\n`);
                    }
                    else {
                        console.log(`\n✅ STREAMS CONSENSUS VALIDATION: All ${preliminaryConsensus.totalWhales} purchases are real buys for ${preliminaryConsensus.tokenSymbol}\n`);
                    }
                    consensusTokens.push(validationResult.cleanedConsensus);
                }
                else {
                    console.log(`\n❌ STREAMS CONSENSUS REJECTED: ${preliminaryConsensus.tokenSymbol}`);
                    console.log(`   Reason: Only ${validationResult.cleanedConsensus?.totalWhales || 0} real buyers`);
                    console.log(`   🚫 Skipping real-time consensus\n`);
                }
            }
        }
        consensusTokens.sort((a, b) => b.consensusStrength - a.consensusStrength);
        for (const consensus of consensusTokens) {
            const consensusId = `${consensus.tokenMint}_${consensus.totalWhales}`;
            if (!this.alertedConsensus.has(consensusId)) {
                this.alertedConsensus.add(consensusId);
                if (consensus.marketData?.marketCap) {
                    logger_1.logger.info(`🚀⚡📊📡 REAL-TIME CONSENSUS: ${consensus.totalWhales} validated buyers | MC: $${this.formatNumber(consensus.marketData.marketCap)} | ${consensus.tokenSymbol}`);
                }
                await this.triggerStreamsConsensusWithValidation(consensus, currentSolPrice);
            }
        }
        if (consensusTokens.length > 0) {
            logger_1.logger.info(`🚀⚡🐋💰📡 Found ${consensusTokens.length} real-time validated consensus signals!`);
        }
    }
    shouldFilterOutToken(purchase) {
        const { tokenMint, tokenSymbol, tokenName, marketData } = purchase;
        if (this.isSOLOrWrappedSOL(tokenMint, tokenSymbol, tokenName)) {
            return { shouldFilter: true, reason: 'SOL/Wrapped SOL/Major token filtered' };
        }
        if (!this.enableTokenFiltering) {
            return { shouldFilter: false, reason: 'Token filtering disabled' };
        }
        if (this.shouldIgnoreToken(tokenMint, tokenSymbol, tokenName)) {
            return { shouldFilter: true, reason: 'In ignore list' };
        }
        if (this.enableMarketCapFiltering && marketData) {
            const marketCapFilter = this.marketDataService.shouldFilterByMarketCap(marketData, tokenSymbol);
            if (marketCapFilter.shouldFilter) {
                return { shouldFilter: true, reason: marketCapFilter.reason };
            }
        }
        return { shouldFilter: false, reason: '' };
    }
    isSOLOrWrappedSOL(tokenMint, tokenSymbol, tokenName) {
        if (this.IGNORED_TOKENS.has(tokenMint)) {
            return true;
        }
        if (tokenSymbol && this.IGNORED_SYMBOLS.has(tokenSymbol.toUpperCase())) {
            return true;
        }
        return false;
    }
    shouldIgnoreToken(tokenMint, tokenSymbol, tokenName) {
        if (this.IGNORED_TOKENS.has(tokenMint)) {
            return true;
        }
        if (tokenSymbol && this.IGNORED_SYMBOLS.has(tokenSymbol.toUpperCase())) {
            return true;
        }
        return false;
    }
    async validateAndCleanConsensus(consensus, tokenMint) {
        logger_1.logger.info(`🔍 Validating consensus for ${consensus.tokenSymbol} - checking for transfers...`);
        const validWhales = [];
        const removedWallets = [];
        const currentIgnoreList = this.tokenWalletIgnoreList.get(tokenMint) || new Set();
        for (const whale of consensus.whales) {
            if (currentIgnoreList.has(whale.walletAddress)) {
                logger_1.logger.info(`🚫 Skipping ${whale.walletName || whale.walletAddress.substring(0, 8)} - already ignored for ${consensus.tokenSymbol}`);
                removedWallets.push(whale.walletAddress);
                continue;
            }
            const isValidPurchase = await this.validateStreamPurchase(whale, tokenMint);
            if (isValidPurchase) {
                validWhales.push(whale);
                logger_1.logger.info(`✅ Valid streams purchase: ${whale.walletName || whale.walletAddress.substring(0, 8)} - $${whale.amountUsd.toFixed(0)}`);
            }
            else {
                this.addWalletToTokenIgnoreList(tokenMint, whale.walletAddress);
                removedWallets.push(whale.walletAddress);
                logger_1.logger.warn(`❌ TRANSFER DETECTED: ${whale.walletName || whale.walletAddress.substring(0, 8)} - ignoring for ${consensus.tokenSymbol} only`);
            }
        }
        if (validWhales.length < this.MIN_WHALES_FOR_CONSENSUS) {
            logger_1.logger.warn(`🚫 Insufficient valid whales: ${validWhales.length}/${this.MIN_WHALES_FOR_CONSENSUS} required for ${consensus.tokenSymbol}`);
            return {
                isValid: false,
                cleanedConsensus: null,
                removedWallets
            };
        }
        logger_1.logger.info(`✅ Valid streams consensus: ${validWhales.length} real buyers for ${consensus.tokenSymbol}`);
        const cleanedConsensus = this.createCleanedConsensus(consensus, validWhales);
        return {
            isValid: true,
            cleanedConsensus,
            removedWallets
        };
    }
    async validateStreamPurchase(whale, tokenMint) {
        try {
            logger_1.logger.info(`🔍 Validating stream purchase: ${whale.walletName || whale.walletAddress.substring(0, 8)}`);
            const validationChecks = {
                hasValidAmount: whale.amountSol > 0 && whale.amountUsd > 0,
                hasSignature: !!whale.signature,
                hasValidTimestamp: whale.timestamp && (Date.now() - whale.timestamp.getTime()) < 600000,
                minimalSpend: whale.amountSol > 0.001
            };
            logger_1.logger.info(`   📊 Stream validation for ${whale.walletAddress.substring(0, 8)}:`);
            logger_1.logger.info(`      Valid Amount: ${validationChecks.hasValidAmount ? '✅' : '❌'} (${whale.amountSol.toFixed(4)} SOL)`);
            logger_1.logger.info(`      Has Signature: ${validationChecks.hasSignature ? '✅' : '❌'}`);
            logger_1.logger.info(`      Recent Timestamp: ${validationChecks.hasValidTimestamp ? '✅' : '❌'}`);
            logger_1.logger.info(`      Minimal Spend: ${validationChecks.minimalSpend ? '✅' : '❌'}`);
            const isRealPurchase = (validationChecks.hasValidAmount &&
                validationChecks.hasSignature &&
                validationChecks.hasValidTimestamp &&
                validationChecks.minimalSpend);
            if (isRealPurchase) {
                logger_1.logger.info(`✅ REAL STREAM PURCHASE confirmed: ${whale.walletAddress.substring(0, 8)} spent ${whale.amountSol.toFixed(4)} SOL`);
            }
            else {
                logger_1.logger.warn(`❌ INVALID STREAM PURCHASE: ${whale.walletAddress.substring(0, 8)}`);
            }
            return isRealPurchase;
        }
        catch (error) {
            logger_1.logger.error(`❌ Error validating stream purchase: ${error}`);
            return false;
        }
    }
    addWalletToTokenIgnoreList(tokenMint, walletAddress) {
        if (!this.tokenWalletIgnoreList.has(tokenMint)) {
            this.tokenWalletIgnoreList.set(tokenMint, new Set());
        }
        const ignoreSet = this.tokenWalletIgnoreList.get(tokenMint);
        ignoreSet.add(walletAddress);
        logger_1.logger.info(`🚫 Added ${walletAddress.substring(0, 8)} to ignore list for token ${tokenMint.substring(0, 8)}`);
    }
    createCleanedConsensus(originalConsensus, validWhales) {
        const totalAmountSol = validWhales.reduce((sum, p) => sum + p.amountSol, 0);
        const totalAmountUsd = validWhales.reduce((sum, p) => sum + p.amountUsd, 0);
        const timestamps = validWhales.map(p => p.timestamp.getTime());
        const firstPurchaseTime = new Date(Math.min(...timestamps));
        const lastPurchaseTime = new Date(Math.max(...timestamps));
        const consensusStrength = validWhales.length * 100 + totalAmountUsd;
        const cleanedConsensus = {
            ...originalConsensus,
            whales: validWhales,
            totalWhales: validWhales.length,
            totalAmountSol,
            totalAmountUsd,
            firstPurchaseTime,
            lastPurchaseTime,
            consensusStrength,
            overallRiskScore: this.calculateOverallRiskScore(originalConsensus.marketData, validWhales.length)
        };
        return cleanedConsensus;
    }
    calculateOverallRiskScore(marketData, whaleCount) {
        let score = 50;
        if (marketData) {
            if (marketData.marketCap) {
                if (marketData.marketCap >= 5000000)
                    score += 20;
                else if (marketData.marketCap >= 1000000)
                    score += 15;
                else if (marketData.marketCap >= 500000)
                    score += 10;
                else if (marketData.marketCap >= 100000)
                    score += 5;
                else
                    score -= 10;
            }
            if (marketData.liquidity) {
                if (marketData.liquidity >= 1000000)
                    score += 15;
                else if (marketData.liquidity >= 500000)
                    score += 10;
                else if (marketData.liquidity >= 100000)
                    score += 5;
                else
                    score -= 5;
            }
            if (marketData.volume24h) {
                if (marketData.volume24h >= 1000000)
                    score += 10;
                else if (marketData.volume24h >= 100000)
                    score += 5;
            }
        }
        score += whaleCount * 8;
        return Math.min(100, Math.max(0, score));
    }
    calculateMarketCapRisk(marketData) {
        if (!marketData.marketCap)
            return 'UNKNOWN';
        const mc = marketData.marketCap;
        if (mc >= 10000000)
            return 'VERY LOW';
        if (mc >= 1000000)
            return 'LOW';
        if (mc >= 500000)
            return 'MEDIUM';
        if (mc >= 100000)
            return 'HIGH';
        return 'VERY HIGH';
    }
    calculateLiquidityRisk(marketData) {
        if (!marketData.liquidity)
            return 'UNKNOWN';
        const liq = marketData.liquidity;
        if (liq >= 1000000)
            return 'VERY LOW';
        if (liq >= 500000)
            return 'LOW';
        if (liq >= 100000)
            return 'MEDIUM';
        if (liq >= 50000)
            return 'HIGH';
        return 'VERY HIGH';
    }
    async triggerStreamsConsensusWithValidation(consensus, currentSolPrice) {
        if (this.isSOLOrWrappedSOL(consensus.tokenMint, consensus.tokenSymbol, consensus.tokenName)) {
            console.log(`🚫 FILTERED STREAMS CONSENSUS: ${consensus.tokenSymbol || consensus.tokenMint.substring(0, 8)} - SOL/Wrapped SOL`);
            return;
        }
        console.log('\n' + '🚨🚀⚡🐋💰📡'.repeat(15));
        console.log('🚨🚀⚡🐋💰📡 REAL-TIME VALIDATED CONSENSUS! 📡💰🐋⚡🚀🚨');
        console.log('🚨🚀⚡🐋💰📡'.repeat(15));
        console.log('🪙 REAL-TIME TOKEN INFORMATION:');
        console.log(`   Token Name: ${consensus.tokenName}`);
        console.log(`   Token Symbol: ${consensus.tokenSymbol}`);
        console.log(`   Token Address: ${consensus.tokenMint}`);
        console.log(`   🐋 Real Whale Count: ${consensus.totalWhales} whales (validated)`);
        console.log(`   ⚡ Source: QuickNode Streams (REAL-TIME)`);
        console.log('');
        const validationInfo = {
            originalCount: consensus.totalWhales,
            removedWallets: []
        };
        await this.telegramBot.sendOptimizedConsensusAlert(consensus, currentSolPrice, this.manualWallets, validationInfo);
        console.log('✅🚀💰📡 REAL-TIME TELEGRAM CONSENSUS SENT!');
    }
    async loadManualWallets() {
        try {
            const configPath = path.join(process.cwd(), this.MANUAL_WALLETS_FILE);
            if (!fs.existsSync(configPath)) {
                await this.createDefaultWalletConfig();
                return;
            }
            const configData = fs.readFileSync(configPath, 'utf8');
            const config = JSON.parse(configData);
            this.MIN_PURCHASE_USD = config.settings.minPurchaseUsd;
            this.MIN_WHALES_FOR_CONSENSUS = config.settings.minWhalesForConsensus || 2;
            if (config.settings.enableTokenFiltering !== undefined) {
                this.enableTokenFiltering = config.settings.enableTokenFiltering;
            }
            if (config.settings.enableMarketCapFiltering !== undefined) {
                this.enableMarketCapFiltering = config.settings.enableMarketCapFiltering;
            }
            this.manualWallets = config.manualWallets.filter(w => w.enabled);
            logger_1.logger.info(`🚀⚡🐋📡 STREAMS: Loaded ${this.manualWallets.length} whale wallets`);
        }
        catch (error) {
            logger_1.logger.error('❌ Failed to load manual wallets:', error);
            this.manualWallets = [];
        }
    }
    async createDefaultWalletConfig() {
        const defaultConfig = {
            manualWallets: [
                {
                    address: "ZnyMYb3XdLnRnpgXoFiorQB1TVFaqVCLXLha1WNGCBS",
                    name: "QUICKNODE WHALE",
                    description: "Real-time whale via QuickNode Streams",
                    enabled: true
                }
            ],
            settings: {
                minPurchaseUsd: 50,
                checkIntervalSeconds: 90,
                enableQualifiedWallets: false,
                enableManualWallets: true,
                minWhalesForConsensus: 2,
                enableTokenFiltering: true,
                filterStablecoins: true,
                filterWrappedTokens: true,
                customIgnoredTokens: [],
                customIgnoredSymbols: [],
                enableMarketCapFiltering: true,
                maxMarketCapForAlerts: 2000000,
                minMarketCapForAlerts: 0
            }
        };
        const configPath = path.join(process.cwd(), this.MANUAL_WALLETS_FILE);
        fs.writeFileSync(configPath, JSON.stringify(defaultConfig, null, 2));
        logger_1.logger.info(`📝 Created QuickNode Streams ${this.MANUAL_WALLETS_FILE}`);
    }
    async startMonitoring() {
        if (this.isMonitoring) {
            logger_1.logger.warn('⚠️ QuickNode Streams monitoring already running');
            return;
        }
        logger_1.logger.info('🚀⚡💰📡 Starting QUICKNODE STREAMS WHALE MONITOR...');
        try {
            await this.loadManualWallets();
            if (this.manualWallets.length === 0) {
                await this.createDefaultWalletConfig();
                logger_1.logger.warn('❌ No manual wallets configured. Created default config.');
                console.log('\n🔧 PLEASE ADD WALLETS TO manualWallets.json AND RESTART!');
                return;
            }
            const telegramStatus = this.telegramBot.getBotStatus();
            const currentSolPrice = this.solPriceService.getCurrentPrice();
            this.isMonitoring = true;
            logger_1.logger.info(`🚀⚡💰📡 QUICKNODE STREAMS: Monitoring ${this.manualWallets.length} wallets`);
            logger_1.logger.info(`💰 SOL Price: $${currentSolPrice.toFixed(2)}`);
            this.displayStreamsStatus();
            this.server = this.app.listen(this.webhookPort, () => {
                logger_1.logger.info(`🚀📡 QuickNode webhook server running on port ${this.webhookPort}`);
                console.log(`📡 Webhook URL: http://localhost:${this.webhookPort}/webhook/quicknode`);
            });
            console.log('\n🚀📡 SETUP INSTRUCTIONS FOR QUICKNODE STREAMS:');
            console.log('1. Go to QuickNode Dashboard > Streams');
            console.log('2. Create new Stream with these settings:');
            console.log('   - Network: Solana Mainnet');
            console.log('   - Stream Type: Account Activity');
            console.log(`   - Webhook URL: http://YOUR_SERVER_IP:${this.webhookPort}/webhook/quicknode`);
            console.log('   - Accounts to monitor: (copy from manualWallets.json)');
            console.log('\n🐋 WHALE WALLETS TO ADD TO QUICKNODE STREAM:');
            this.manualWallets.forEach((wallet, index) => {
                console.log(`${index + 1}. ${wallet.address} (${wallet.name})`);
            });
            console.log('\n3. Set filters: Only "successful" transactions');
            console.log('4. Enable the stream');
            console.log('5. Your bot will receive real-time notifications!');
            console.log('\n🚀📡 MAJOR BENEFITS:');
            console.log('   ⚡ REAL-TIME detection (no delays!)');
            console.log('   💰 99%+ RPC cost reduction');
            console.log('   🎯 Same consensus logic');
            console.log('   🚨 Enhanced rug check');
            console.log('   🔍 Transfer validation');
        }
        catch (error) {
            logger_1.logger.error('❌ Failed to start QuickNode Streams monitoring:', error);
            throw error;
        }
    }
    async stopMonitoring() {
        if (this.server) {
            this.server.close();
            this.server = null;
        }
        this.isMonitoring = false;
        logger_1.logger.info('🛑 QuickNode Streams monitoring stopped');
    }
    displayStreamsStatus() {
        const telegramStatus = this.telegramBot.getBotStatus();
        const currentSolPrice = this.solPriceService.getCurrentPrice();
        const priceAge = this.solPriceService.getPriceAge();
        console.log('\n' + '🚀⚡💰📡'.repeat(20));
        console.log('🚀⚡💰📡 QUICKNODE STREAMS WHALE MONITOR! 📡💰⚡🚀');
        console.log('🚀⚡💰📡'.repeat(20));
        console.log(`💰 SOL Price: $${currentSolPrice.toFixed(2)} (${priceAge}) - 2min intervals`);
        console.log(`📊 Market Cap Data: ENABLED (30min cache)`);
        console.log(`🚨 Rug Check: ENHANCED with detailed reasons (30min cache)`);
        console.log(`🔍 Transfer Validation: ENABLED`);
        console.log(`💎 Market Cap Filtering: ${this.enableMarketCapFiltering ? 'ENABLED' : 'DISABLED'}`);
        console.log(`🚫 Token Filtering: ${this.enableTokenFiltering ? 'ENABLED' : 'DISABLED'}`);
        console.log(`🐋 Manual Wallets: ${this.manualWallets.length}`);
        console.log(`💰 Min Purchase Alert: $${this.MIN_PURCHASE_USD}`);
        console.log(`🐋 Min Whales for Consensus: ${this.MIN_WHALES_FOR_CONSENSUS} whales`);
        console.log(`📡 Webhook Port: ${this.webhookPort}`);
        console.log(`🤖 Telegram Bot: ${telegramStatus.enabled ? '✅ ENABLED' : '❌ DISABLED'}`);
        console.log(`🚨 STATUS: QUICKNODE STREAMS - REAL-TIME!`);
        console.log('🚀⚡💰📡'.repeat(20));
        console.log('📍 QUICKNODE STREAMS MONITORING:');
        this.manualWallets.forEach(wallet => {
            console.log(`   📡⚡ ${wallet.name}: ${wallet.address.substring(0, 12)}...`);
        });
        console.log('🚀⚡💰📡'.repeat(20));
        console.log('🚀⚡💰📡 REAL-TIME: Instant whale detection via QuickNode Streams!');
        console.log('🔍💰 VALIDATION: Real purchases only, transfers filtered out!');
        console.log('🎯💰 RANGE: $0 - $2M market cap for early opportunities!');
        console.log('');
    }
    async testWallet(walletAddress) {
        const currentSolPrice = this.solPriceService.getCurrentPrice();
        logger_1.logger.info(`🚀⚡💰📡 QUICKNODE STREAMS: Testing wallet ${walletAddress} with SOL: ${currentSolPrice.toFixed(2)}`);
        try {
            console.log('🤖💰📡 Sending QuickNode Streams Telegram test...');
            await this.telegramBot.sendTestMessage();
        }
        catch (error) {
            logger_1.logger.error('❌💰📡 QuickNode Streams test failed:', error);
        }
    }
    async forceUpdateSolPrice() {
        return await this.solPriceService.forceUpdate();
    }
    getTelegramStatus() {
        return this.telegramBot.getBotStatus();
    }
    getCurrentSolPrice() {
        return this.solPriceService.getCurrentPrice();
    }
    getSolPriceAge() {
        return this.solPriceService.getPriceAge();
    }
    getMarketCapFilteringStatus() {
        return {
            enabled: this.enableMarketCapFiltering,
            maxMarketCap: this.MAX_MARKET_CAP_FOR_ALERTS,
            minMarketCap: this.MIN_MARKET_CAP_FOR_ALERTS,
            maxMarketCapFormatted: this.formatNumber(this.MAX_MARKET_CAP_FOR_ALERTS),
            minMarketCapFormatted: this.formatNumber(this.MIN_MARKET_CAP_FOR_ALERTS)
        };
    }
    clearMarketCache() {
        this.marketDataService.clearMarketCache();
        logger_1.logger.info('🚀📊🧹 Market cap cache cleared');
    }
    clearTokenInfoCache() {
        this.marketDataService.clearTokenInfoCache();
        logger_1.logger.info('🚀🔍🧹 Token info cache cleared');
    }
    clearRugCheckCache() {
        this.telegramBot.clearRugCheckCache();
        logger_1.logger.info('🚀🚨🧹 Enhanced rug check cache cleared');
    }
    clearAllIgnoredWallets() {
        const totalTokens = this.tokenWalletIgnoreList.size;
        this.tokenWalletIgnoreList.clear();
        logger_1.logger.info(`🧹 Cleared ignored wallets for ${totalTokens} tokens`);
    }
    getIgnoredWalletsStats() {
        const tokenBreakdown = [];
        let totalIgnoredEntries = 0;
        for (const [tokenMint, walletSet] of this.tokenWalletIgnoreList.entries()) {
            tokenBreakdown.push({
                tokenMint: tokenMint.substring(0, 8) + '...',
                ignoredWallets: walletSet.size
            });
            totalIgnoredEntries += walletSet.size;
        }
        return {
            totalTokensWithIgnoredWallets: this.tokenWalletIgnoreList.size,
            totalIgnoredEntries,
            tokenBreakdown
        };
    }
    getStreamsStats() {
        const marketStats = this.marketDataService.getOptimizedStats();
        return {
            marketCacheSize: marketStats.marketCacheSize,
            tokenInfoCacheSize: marketStats.tokenInfoCacheSize,
            recentPurchasesSize: this.recentWhalePurchases.size,
            webhookPort: this.webhookPort,
            rugCheckCacheSize: this.telegramBot.getRugCheckCacheStats().size,
            ignoredWalletsStats: this.getIgnoredWalletsStats()
        };
    }
}
exports.QuickNodeStreamsWhaleMonitor = QuickNodeStreamsWhaleMonitor;
async function startQuickNodeStreamsMonitoring() {
    const monitor = new QuickNodeStreamsWhaleMonitor();
    try {
        logger_1.logger.info('🚀⚡💰📡 Starting QUICKNODE STREAMS Whale Monitor...');
        await monitor.startMonitoring();
        const telegramStatus = monitor.getTelegramStatus();
        const currentSolPrice = monitor.getCurrentSolPrice();
        const priceAge = monitor.getSolPriceAge();
        console.log(`✅💰 SOL Price: $${currentSolPrice.toFixed(2)} (${priceAge}) - 2min intervals`);
        console.log(`✅📊 Market Cap Data: ENABLED (30min cache)`);
        console.log(`✅🚨 Rug Check: ENHANCED with detailed reasons (30min cache)`);
        console.log(`✅🏆 Whale Quality Analysis: ENABLED`);
        console.log(`✅🔗 Whale Wallet Links: ENABLED`);
        console.log(`✅💎 Quality Indicators: ENABLED`);
        console.log(`✅📈 Enhanced Risk Assessment: ENABLED`);
        console.log(`✅🔍 Transfer Validation: ENABLED`);
        console.log(`✅📡 Real-time Processing: QuickNode Streams`);
        console.log(`✅🎯 Market Cap Range: $0 - $2M`);
        console.log(`✅💰 99%+ RPC Cost Reduction!`);
        if (telegramStatus.enabled && telegramStatus.configured) {
            console.log('✅📱 Telegram Bot: Ready with REAL-TIME alerts!');
        }
        else {
            console.log('💡📱 Telegram Bot: Configure telegram.json to enable alerts');
        }
        setInterval(() => {
            const price = monitor.getCurrentSolPrice();
            const age = monitor.getSolPriceAge();
            const stats = monitor.getStreamsStats();
            console.log(`🚀💰📡 SOL: $${price.toFixed(2)} (${age}) | Cache: ${stats.marketCacheSize} market, ${stats.tokenInfoCacheSize} tokens, ${stats.rugCheckCacheSize} rug checks | Port: ${stats.webhookPort} | Ignored: ${stats.ignoredWalletsStats.totalIgnoredEntries} transfers`);
        }, 120000);
        process.on('SIGINT', async () => {
            logger_1.logger.info('🛑🚀💰📡 Stopping QuickNode Streams monitor...');
            await monitor.stopMonitoring();
            process.exit(0);
        });
        process.on('SIGTERM', async () => {
            logger_1.logger.info('🛑🚀💰📡 Stopping QuickNode Streams monitor...');
            await monitor.stopMonitoring();
            process.exit(0);
        });
        process.stdin.resume();
    }
    catch (error) {
        logger_1.logger.error('❌🚀💰📡 QuickNode Streams monitor failed:', error);
        process.exit(1);
    }
}
async function testQuickNodeStreamsWallet(walletAddress) {
    const monitor = new QuickNodeStreamsWhaleMonitor();
    try {
        const currentSolPrice = monitor.getCurrentSolPrice();
        logger_1.logger.info(`🚀⚡💰📡 Testing wallet with QuickNode Streams: ${walletAddress} with SOL: $${currentSolPrice.toFixed(2)}`);
        await monitor.testWallet(walletAddress);
        process.exit(0);
    }
    catch (error) {
        logger_1.logger.error('❌🚀💰📡 QuickNode Streams test failed:', error);
        process.exit(1);
    }
}
async function showQuickNodeStreamsStats() {
    try {
        const monitor = new QuickNodeStreamsWhaleMonitor();
        const stats = monitor.getStreamsStats();
        const mcStatus = monitor.getMarketCapFilteringStatus();
        console.log('\n🚀⚡💰📡 QUICKNODE STREAMS WHALE MONITOR STATISTICS');
        console.log('═'.repeat(80));
        console.log(`💾 Market Cache: ${stats.marketCacheSize} entries (30min TTL)`);
        console.log(`🔍 Token Info Cache: ${stats.tokenInfoCacheSize} entries (15min TTL)`);
        console.log(`🚨 Enhanced Rug Check Cache: ${stats.rugCheckCacheSize} entries (30min TTL)`);
        console.log(`🐋 Recent Purchases: ${stats.recentPurchasesSize} tokens tracked`);
        console.log(`📡 Webhook Port: ${stats.webhookPort}`);
        console.log(`💎 Market Cap Filtering: ${mcStatus.enabled ? 'ENABLED' : 'DISABLED'}`);
        if (mcStatus.enabled) {
            console.log(`💰 Alert Range: $${mcStatus.minMarketCapFormatted} - $${mcStatus.maxMarketCapFormatted}`);
        }
        console.log('\n🔍 VALIDATION SYSTEM STATISTICS:');
        console.log(`🚫 Tokens with Ignored Wallets: ${stats.ignoredWalletsStats.totalTokensWithIgnoredWallets}`);
        console.log(`📊 Total Ignored Entries: ${stats.ignoredWalletsStats.totalIgnoredEntries}`);
        if (stats.ignoredWalletsStats.tokenBreakdown.length > 0) {
            console.log('   📋 Breakdown by Token:');
            stats.ignoredWalletsStats.tokenBreakdown.forEach((token, index) => {
                console.log(`      ${index + 1}. ${token.tokenMint}: ${token.ignoredWallets} ignored wallets`);
            });
        }
        console.log('\n📡 QUICKNODE STREAMS FEATURES:');
        console.log('   ⚡ Real-time transaction detection (no polling!)');
        console.log('   💰 99%+ RPC cost reduction vs traditional polling');
        console.log('   🎯 Instant whale alerts (no 90s delay)');
        console.log('   🔍 Same validation and consensus logic');
        console.log('   🚨 Enhanced rug check with detailed reasons');
        console.log('\n🚀 MAJOR ADVANTAGES OVER POLLING:');
        console.log('   📡 Real-time: Instant notifications vs 90s delays');
        console.log('   💰 Cost: ~$1/month vs $100s/month in RPC costs');
        console.log('   🎯 Accuracy: No missed transactions');
        console.log('   ⚡ Speed: Immediate processing');
        console.log('   🔄 Reliability: Push-based vs pull-based');
        process.exit(0);
    }
    catch (error) {
        logger_1.logger.error('❌ Show QuickNode Streams stats failed:', error);
        process.exit(1);
    }
}
async function clearQuickNodeStreamsCaches() {
    try {
        const monitor = new QuickNodeStreamsWhaleMonitor();
        console.log('🚀🧹📡 Clearing QuickNode Streams caches and validation data...');
        monitor.clearMarketCache();
        monitor.clearTokenInfoCache();
        monitor.clearRugCheckCache();
        monitor.clearAllIgnoredWallets();
        console.log('✅🚀📡 All QuickNode Streams caches and validation data cleared!');
        process.exit(0);
    }
    catch (error) {
        logger_1.logger.error('❌ Clear caches failed:', error);
        process.exit(1);
    }
}
const args = process.argv.slice(2);
if (args.length === 0) {
    startQuickNodeStreamsMonitoring();
}
else {
    const command = args[0].toLowerCase();
    switch (command) {
        case 'test':
            if (args[1]) {
                testQuickNodeStreamsWallet(args[1]);
            }
            else {
                console.log('❌ Please provide a wallet address to test');
                console.log('💡 Usage: npm run monitor-quicknode-streams test <wallet_address>');
                process.exit(1);
            }
            break;
        case 'stats':
        case 'statistics':
            showQuickNodeStreamsStats();
            break;
        case 'clear-cache':
        case 'clear':
            clearQuickNodeStreamsCaches();
            break;
        case 'help':
        case '--help':
        case '-h':
            console.log('\n🚀⚡💰📡 QUICKNODE STREAMS WHALE MONITOR! 📡💰⚡🚀');
            console.log('═'.repeat(80));
            console.log('📡 QUICKNODE STREAMS INTEGRATION:');
            console.log('   ⚡ Real-time transaction detection via webhook');
            console.log('   💰 99%+ RPC cost reduction (from $100s to $1-5/month)');
            console.log('   🎯 Instant whale alerts (no 90-second delays)');
            console.log('   🔄 Push-based notifications vs polling');
            console.log('   📊 Same consensus logic and validation');
            console.log('');
            console.log('🚨 ENHANCED RUG CHECK (SAME AS BEFORE):');
            console.log('   ✅ Proper status: SAFE/DANGER/WARNING');
            console.log('   🔍 Detailed reasons: "Top 10 holders high ownership"');
            console.log('   📊 Individual alerts: 2 reasons, Consensus: 3 reasons');
            console.log('   🚨 Uses rugcheck.xyz API with enhanced parsing');
            console.log('');
            console.log('🔍 VALIDATION SYSTEM (SAME AS BEFORE):');
            console.log('   ✅ Real purchase detection vs transfers');
            console.log('   🚫 Token-specific wallet ignoring');
            console.log('   📊 Automatic consensus recalculation');
            console.log('   💎 SOL spending verification');
            console.log('   📱 Validation info in Telegram alerts');
            console.log('');
            console.log('📋 COMMANDS:');
            console.log('   npm run monitor-quicknode-streams           - Start monitoring');
            console.log('   npm run monitor-quicknode-streams test <wallet> - Test wallet');
            console.log('   npm run monitor-quicknode-streams stats     - Show statistics');
            console.log('   npm run monitor-quicknode-streams clear-cache - Clear caches');
            console.log('   npm run monitor-quicknode-streams help      - Show this help');
            console.log('');
            console.log('🏗️ SETUP STEPS:');
            console.log('   1. Start the bot: npm run monitor-quicknode-streams');
            console.log('   2. Go to QuickNode Dashboard > Streams');
            console.log('   3. Create Account Activity Stream');
            console.log('   4. Add webhook: http://YOUR_SERVER:3000/webhook/quicknode');
            console.log('   5. Add whale wallet addresses from manualWallets.json');
            console.log('   6. Enable stream → Get real-time alerts!');
            console.log('');
            console.log('🎯 PERFECT FOR:');
            console.log('   ⚡ Instant whale detection (real-time)');
            console.log('   💰 Massive cost savings (99%+ reduction)');
            console.log('   🚨 Enhanced rug assessment with detailed reasons');
            console.log('   💎 Quality signals ($0-$2M range)');
            console.log('   🔍 Real purchases only (no transfer noise)');
            console.log('   🤖 Immediate validated alerts');
            console.log('   📈 Active trading opportunities');
            console.log('═'.repeat(80));
            process.exit(0);
            break;
        case 'version':
            console.log('🚀⚡📡 QuickNode Streams Whale Monitor v3.0');
            console.log('💰 99%+ RPC cost reduction via real-time streams');
            console.log('🔍 Transfer validation prevents false positives');
            console.log('🚨 Enhanced rug check with detailed reasons');
            console.log('⚡ Instant alerts vs 90-second polling delays');
            process.exit(0);
            break;
        default:
            console.log(`❌ Unknown command: ${command}`);
            console.log('💡 Available commands:');
            console.log('   npm run monitor-quicknode-streams              - Start monitoring');
            console.log('   npm run monitor-quicknode-streams test <wallet> - Test wallet');
            console.log('   npm run monitor-quicknode-streams stats        - Show statistics');
            console.log('   npm run monitor-quicknode-streams clear-cache  - Clear caches');
            console.log('   npm run monitor-quicknode-streams help         - Show help');
            process.exit(1);
    }
}
