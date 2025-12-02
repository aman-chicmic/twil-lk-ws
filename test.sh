#!/bin/bash

# Test script for Twilio WebSocket Server
# This script tests all endpoints and WebSocket connection

PORT=${PORT:-3002}
BASE_URL="http://localhost:${PORT}"

echo "=========================================="
echo "Testing Twilio WebSocket Server"
echo "=========================================="
echo ""

# Test 1: Health Check
echo "1️⃣  Testing Health Check Endpoint"
echo "   GET ${BASE_URL}/health"
echo "---"
curl -s "${BASE_URL}/health" | jq '.' || curl -s "${BASE_URL}/health"
echo ""
echo ""

# Test 2: Twiml Endpoint (localhost)
echo "2️⃣  Testing Twiml Endpoint (localhost)"
echo "   GET ${BASE_URL}/twiml"
echo "---"
curl -s "${BASE_URL}/twiml"
echo ""
echo ""

# Test 3: Twiml Endpoint with Host header (simulating ngrok)
echo "3️⃣  Testing Twiml Endpoint (with Host header)"
echo "   GET ${BASE_URL}/twiml -H 'Host: 75ccb9467206.ngrok-free.app'"
echo "---"
curl -s "${BASE_URL}/twiml" -H "Host: 75ccb9467206.ngrok-free.app"
echo ""
echo ""

# Test 4: Twiml Endpoint with X-Forwarded-Proto (simulating HTTPS proxy)
echo "4️⃣  Testing Twiml Endpoint (with forwarded headers)"
echo "   GET ${BASE_URL}/twiml -H 'X-Forwarded-Proto: https' -H 'Host: example.ngrok-free.app'"
echo "---"
curl -s "${BASE_URL}/twiml" -H "X-Forwarded-Proto: https" -H "Host: example.ngrok-free.app"
echo ""
echo ""

# Test 5: WebSocket connection test
echo "5️⃣  Testing WebSocket Connection"
echo "   Using Node.js test client..."
echo "---"
if command -v node &> /dev/null; then
  node test-ws-client.js "ws://localhost:${PORT}/media"
else
  echo "❌ Node.js not found. Install it to test WebSocket connections."
  echo ""
  echo "Alternative: Install wscat and run:"
  echo "   npm install -g wscat"
  echo "   wscat -c ws://localhost:${PORT}/media"
fi
echo ""

echo "=========================================="
echo "Test Complete!"
echo "=========================================="

