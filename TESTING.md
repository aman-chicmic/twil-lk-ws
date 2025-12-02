# Testing Guide

This guide explains how to manually test your Twilio WebSocket server before using Twilio.

## Quick Tests

### 1. Health Check (curl/Postman)
```bash
curl http://localhost:3002/health
```

Expected response:
```json
{"status":"ok","port":3002,"wsPath":"/media"}
```

### 2. Test Twiml Endpoint (curl/Postman)
```bash
# Localhost
curl http://localhost:3002/twiml

# With ngrok-style headers (simulating Twilio request)
curl http://localhost:3002/twiml \
  -H "Host: your-ngrok-url.ngrok-free.app" \
  -H "X-Forwarded-Proto: https"
```

Check the server logs to see what stream URL was generated!

### 3. Test WebSocket Connection

#### Option A: Using the Node.js test client (Recommended)
```bash
npm run test
# or
node test-ws-client.js ws://localhost:3002/media
```

This simulates what Twilio does:
- Connects to your WebSocket
- Sends a "start" event
- Sends sample media packets

#### Option B: Using wscat (if installed)
```bash
# Install wscat globally
npm install -g wscat

# Connect
wscat -c ws://localhost:3002/media

# Then manually send messages:
{"event":"start","streamSid":"MZ123","callSid":"CA456"}

{"event":"media","streamSid":"MZ123","media":{"track":"inbound","chunk":"1","payload":"//8="}}
```

#### Option C: Using Postman
1. Create a new WebSocket request
2. URL: `ws://localhost:3002/media`
3. Connect
4. Send JSON messages (see format above)

### 4. Run All Tests
```bash
./test.sh
# or
npm run test:all
```

## What to Look For

### ✅ Success Indicators:
- Server logs show: `Twilio WSS connected`
- WebSocket client receives connection confirmation
- No error messages in server logs

### ❌ Common Issues:

1. **Connection refused**
   - Check if server is running on the correct port
   - Verify WebSocket path matches (`/media`)

2. **Can't parse message**
   - Make sure messages are valid JSON
   - Check server logs for parsing errors

3. **WebSocket URL is relative instead of absolute**
   - Check `PUBLIC_HOST` environment variable
   - Look at the generated stream URL in Twiml logs

## Testing with Different Hosts

When testing with ngrok or other proxies:

```bash
# Set PUBLIC_HOST in .env or environment
export PUBLIC_HOST=https://your-ngrok-url.ngrok-free.app

# Then test
curl http://localhost:3002/twiml
```

The generated stream URL should be: `wss://your-ngrok-url.ngrok-free.app/media`

## Troubleshooting

### Check Server Logs
The server logs will show:
- All HTTP requests
- WebSocket connection attempts
- Generated stream URLs
- Any errors

### Test WebSocket URL Format
The stream URL in Twiml should be:
- ✅ `wss://example.com/media` (absolute, secure)
- ✅ `ws://localhost:3002/media` (absolute, local)
- ❌ `/media` (relative - won't work with Twilio)

### Verify WebSocket Path
The WebSocket path must match exactly. Default is `/media` but can be changed via `TWILIO_WS_PATH` env variable.

