#!/usr/bin/env node

/**
 * WebSocket Test Client
 * Simulates what Twilio does when connecting to your WebSocket server
 * 
 * Usage:
 *   node test-ws-client.js [ws://localhost:3002/media]
 */

const WebSocket = require('ws');

const WS_URL = process.argv[2] || 'ws://localhost:3002/media';

console.log(`Connecting to: ${WS_URL}`);
console.log('---');

const ws = new WebSocket(WS_URL);

ws.on('open', () => {
  console.log('✅ WebSocket connection opened!');
  
  // Simulate Twilio's "start" event
  const startEvent = {
    event: 'start',
    streamSid: 'MZ' + Date.now(),
    accountSid: 'AC' + Date.now(),
    callSid: 'CA' + Date.now(),
    tracks: ['inbound', 'outbound'],
    mediaFormat: {
      encoding: 'audio/x-mulaw',
      sampleRate: 8000
    }
  };
  
  console.log('\n📤 Sending "start" event:');
  console.log(JSON.stringify(startEvent, null, 2));
  ws.send(JSON.stringify(startEvent));
  
  // Simulate sending some media packets (base64 encoded mulaw)
  console.log('\n📤 Sending sample media packets...');
  setTimeout(() => {
    for (let i = 0; i < 3; i++) {
      const mediaEvent = {
        event: 'media',
        streamSid: startEvent.streamSid,
        media: {
          track: 'inbound',
          chunk: (i + 1).toString(),
          timestamp: Date.now().toString(),
          payload: Buffer.from([0xff, 0xff, 0x00, 0x00]).toString('base64') // Sample mulaw data
        }
      };
      ws.send(JSON.stringify(mediaEvent));
    }
    
    console.log('\n✅ Test complete. Connection will stay open for 5 seconds...');
    setTimeout(() => {
      console.log('Closing connection...');
      ws.close();
    }, 5000);
  }, 1000);
});

ws.on('message', (data) => {
  console.log('\n📥 Received message from server:');
  try {
    const msg = JSON.parse(data.toString());
    console.log(JSON.stringify(msg, null, 2));
  } catch (e) {
    console.log(data.toString());
  }
});

ws.on('error', (error) => {
  console.error('\n❌ WebSocket error:', error.message);
  console.error('Full error:', error);
  process.exit(1);
});

ws.on('close', (code, reason) => {
  console.log(`\n🔌 WebSocket closed: code=${code}, reason=${reason.toString()}`);
  process.exit(0);
});

// Handle Ctrl+C gracefully
process.on('SIGINT', () => {
  console.log('\n\nShutting down...');
  ws.close();
});

