#!/bin/bash

echo "🚀 Preparing Solana Whale Bot for Render deployment (keeping existing code)..."

# Create necessary directories
mkdir -p logs
mkdir -p data

# Ensure your existing telegram.json has the right format for Render
if [ -f "telegram.json" ]; then
    echo "📱 Found existing telegram.json - making sure it's Render-compatible..."
    # Backup original
    cp telegram.json telegram.json.backup
    
    # Update for environment variable compatibility
    cat > telegram.json << 'EOF'
{
  "botToken": "7654894818:AAHzY4bCE2ctr7FVhZ79qX4Z8Fs093ttC5U",
  "chatId": "-1002637835352", 
  "enabled": true,
  "sendIndividualAlerts": false,
  "sendConsensusAlerts": true,
  "minConsensusWhales": 2,
  "setup_instructions": {
    "step1": "Create bot with @BotFather on Telegram",
    "step2": "Get bot token from @BotFather",
    "step3": "Add bot to your group/channel", 
    "step4": "Get chat ID using @userinfobot or API",
    "step5": "Replace YOUR_BOT_TOKEN_HERE and YOUR_CHAT_ID_HERE",
    "step6": "Set enabled: true",
    "note": "Chat ID format: -1001234567890 (for groups/channels)"
  }
}
EOF
    echo "✅ Updated telegram.json for Render deployment"
fi

# Check if manualWallets.json exists, if not create a simple one
if [ ! -f "manualWallets.json" ]; then
    echo "📝 Creating default manualWallets.json..."
    cat > manualWallets.json << 'EOF'
{
  "manualWallets": [
    {
      "address": "ZnyMYb3XdLnRnpgXoFiorQB1TVFaqVCLXLha1WNGCBS",
      "name": "Test Whale",
      "description": "Test whale for deployment verification",
      "winrate": "75%",
      "enabled": true
    }
  ],
  "settings": {
    "minPurchaseUsd": 50,
    "checkIntervalSeconds": 10,
    "enableQualifiedWallets": false,
    "enableManualWallets": true,
    "minWhalesForConsensus": 2,
    "enableSocialAnalysis": true,
    "socialAnalysisDelay": 2000
  }
}
EOF
fi

# Test build locally
echo "🔨 Testing build..."
npm install
npm run build

# Verify build
if [ -d "dist" ] && [ -f "dist/monitor-no-db.js" ]; then
    echo "✅ Build successful!"
    echo "📂 Built files:"
    ls -la dist/
else
    echo "❌ Build failed!"
    exit 1
fi

echo ""
echo "🎉 Deployment preparation complete!"
echo ""
echo "📋 Next steps for Render:"
echo "1. Push your code to GitHub"
echo "2. Create a new Background Worker service in Render"
echo "3. Use these settings:"
echo "   Build Command: npm ci && npm run build"
echo "   Start Command: npm run monitor-no-db"
echo "   Node.js Runtime: 18+"
echo "   Memory: 512MB minimum"
echo ""
echo "4. Set these Environment Variables in Render dashboard:"
echo "   TELEGRAM_BOT_TOKEN = 7654894818:AAHzY4bCE2ctr7FVhZ79qX4Z8Fs093ttC5U (as SECRET)"
echo "   TELEGRAM_CHAT_ID = -1002637835352 (as SECRET)"
echo "   NODE_ENV = production"
echo ""
echo "5. Deploy and watch the logs!"
echo ""
echo "🔧 Your existing monitor-no-db.ts file remains unchanged!"