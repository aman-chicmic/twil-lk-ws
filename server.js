const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const { Readable } = require('stream');
const ffmpegPath = require('@ffmpeg-installer/ffmpeg').path;
const ffmpeg = require('fluent-ffmpeg');
ffmpeg.setFfmpegPath(ffmpegPath);
const { createToken } = require('./livekit_token');
const { Room, AudioSource, LocalAudioTrack, RoomEvent, Track, TrackKind, TrackSource, AudioStream, AudioFrame } = require('@livekit/rtc-node');
require('dotenv').config();

const PORT = process.env.PORT || 8080;
const TWILIO_WS_PATH = process.env.TWILIO_WS_PATH || "/media";
const PUBLIC_HOST = process.env.PUBLIC_HOST || "";

// Initialize Twilio client
const TWILIO_SID = process.env.TWILIO_SID;
const TWILIO_AUTH_TOKEN = process.env.TWILIO_AUTH_TOKEN;
const TWILIO_FROM_NUMBER = process.env.TWILIO_FROM_NUMBER || "+12164467542";
const twilioClient = TWILIO_SID && TWILIO_AUTH_TOKEN ? require("twilio")(TWILIO_SID, TWILIO_AUTH_TOKEN) : null;

let lkRoom = null;
let lkAudioSource = null;
let twilioWsConnection = null; // Store the active Twilio WebSocket connection
let trackPublished = false; // Track if our audio track has been published

// Store agentId by CallSid - Twilio sends CallSid when requesting TwiML
const callAgentMap = new Map(); // Map<CallSid, agentId>

// Pure JavaScript mulaw to PCM converter (G.711 μ-law)
// Avoids FFmpeg issues with mulaw input streams
// Standard μ-law decoding formula
function mulawToPcmNative(mulawBuffer) {
  const pcmBuffer = Buffer.alloc(mulawBuffer.length * 2);
  
  const MULAW_BIAS = 33;
  const MULAW_MAX = 32635; // Maximum value for 14-bit input
  
  for (let i = 0; i < mulawBuffer.length; i++) {
    let mulawByte = mulawBuffer[i] ^ 0xFF; // Invert all bits
    
    // Extract sign bit
    const sign = mulawByte & 0x80;
    
    // Extract exponent (3 bits)
    const exponent = (mulawByte & 0x70) >> 4;
    
    // Extract mantissa (4 bits)
    const mantissa = mulawByte & 0x0F;
    
    // Decode to linear PCM using standard μ-law formula
    // linear = (mantissa * 2 + 33) * 2^(exponent) - 33
    let linear = ((mantissa << 1) + MULAW_BIAS) << exponent;
    linear = linear - MULAW_BIAS;
    
    // Apply sign
    if (sign !== 0) {
      linear = -linear;
    }
    
    // Scale to 16-bit range (μ-law represents 14-bit linear, scale to 16-bit)
    // Maximum μ-law value represents ±32635 in linear PCM
    linear = Math.max(-32768, Math.min(32767, linear));
    
    // Write as 16-bit little-endian
    pcmBuffer.writeInt16LE(linear, i * 2);
  }
  
  return pcmBuffer;
}

function mulawToPcm(mulawBuffer, outRate = 8000) {
  return new Promise((resolve, reject) => {
    if (!mulawBuffer || mulawBuffer.length === 0) {
      return reject(new Error("Empty or invalid mulaw buffer"));
    }
    
    // Ensure we have a proper Buffer
    const buffer = Buffer.isBuffer(mulawBuffer) ? mulawBuffer : Buffer.from(mulawBuffer);
    
    try {
      // Convert mulaw to PCM at 8kHz using native decoder
      // No resampling needed - LiveKit AudioSource will handle 8kHz
      if (!buffer || buffer.length === 0) {
        return reject(new Error("Empty buffer in mulawToPcm"));
      }
      const pcm8k = mulawToPcmNative(buffer);
      if (!pcm8k || pcm8k.length === 0) {
        return reject(new Error("Native decoder returned empty buffer"));
      }
      resolve(pcm8k);
    } catch (error) {
      console.error("❌ Error in mulawToPcm native decoder:");
      console.error("  Error:", error.message);
      console.error("  Buffer length:", buffer ? buffer.length : "null");
      reject(error);
    }
  });
}

function pcmToMulaw(pcmBuffer, inRate = 48000) {
  return new Promise((resolve, reject) => {
    if (!pcmBuffer || pcmBuffer.length === 0) {
      return reject(new Error("Empty or invalid PCM buffer"));
    }
    
    if (!Buffer.isBuffer(pcmBuffer)) {
      return reject(new Error("pcmBuffer must be a Buffer, got: " + typeof pcmBuffer));
    }
    
    // Ensure buffer length is even (16-bit samples = 2 bytes per sample)
    if (pcmBuffer.length % 2 !== 0) {
      console.warn("⚠️  PCM buffer length is odd, truncating last byte");
      pcmBuffer = pcmBuffer.slice(0, pcmBuffer.length - 1);
    }
    
    const chunks = [];
    
    // Create a readable stream from the buffer
    const inputStream = new Readable();
    inputStream.push(pcmBuffer);
    inputStream.push(null); // End the stream
    
    const proc = ffmpeg()
      .input(inputStream)
      .inputFormat("s16le")  // 16-bit signed little-endian PCM
      .audioFrequency(inRate) // input sample rate (high quality from LiveKit)
      .audioChannels(1)
      // Use high-quality resampling: soxr resampler with high precision
      // Then boost volume by 6dB (2x) and normalize to prevent clipping
      .audioFilters("aresample=resampler=soxr:osr=8000:precision=28:cheby=1,volume=6dB,highpass=f=80,lowpass=f=3400")
      .outputOptions(["-f mulaw", "-ar 8000", "-ac 1"])
      .on("error", (err) => {
        console.error("═══════════════════════════════════════════");
        console.error("❌ FFmpeg conversion error:");
        console.error("  Full error message:", err.message);
        console.error("  Error code:", err.code);
        console.error("  Buffer length:", pcmBuffer.length, "bytes");
        console.error("  Sample rate:", inRate);
        console.error("  Expected samples:", pcmBuffer.length / 2);
        console.error("  First 20 bytes (hex):", pcmBuffer.slice(0, 20).toString('hex'));
        if (err.stderr) {
          console.error("  FFmpeg stderr:", err.stderr.toString().substring(0, 500));
        }
        console.error("═══════════════════════════════════════════");
        reject(err);
      })
      .on("end", () => resolve(Buffer.concat(chunks)))
      .pipe();
    proc.on("data", (c) => chunks.push(c));
  });
}

let audioFrameCount = 0; // Count for outgoing audio (LiveKit → Twilio)
let receivedFrameCount = 0; // Count for incoming audio frames from LiveKit
let incomingMediaCount = 0; // Count for incoming media packets from Twilio → LiveKit
let audioFrameBuffer = Buffer.alloc(0); // Buffer to batch audio frames
let incomingMulawBuffer = Buffer.alloc(0); // Buffer to batch incoming mulaw packets from Twilio
// At 8kHz, 200ms of mulaw = 1600 bytes (20ms per packet × 10 packets = 200ms)
const INCOMING_MULAW_TARGET_SIZE = 1600;
// At 48kHz, 200ms = 9600 samples → 19200 bytes of 16-bit PCM
// Smaller batches mean lower latency but more conversions
const TARGET_BUFFER_SIZE = 19200;

async function sendAudioToTwilio(pcmBuffer, sampleRate = 48000) {
  if (!twilioWsConnection || twilioWsConnection.readyState !== WebSocket.OPEN) {
    return;
  }

  if (!twilioWsConnection.streamSid) {
    console.warn("⚠️  Cannot send audio: streamSid not set");
    return;
  }

  try {
    // Ensure we have a Buffer with 16-bit PCM data
    let pcmBufferToUse = pcmBuffer;

    if (!Buffer.isBuffer(pcmBuffer)) {
      if (pcmBuffer instanceof Int16Array) {
        pcmBufferToUse = Buffer.from(pcmBuffer.buffer, pcmBuffer.byteOffset, pcmBuffer.byteLength);
      } else if (Array.isArray(pcmBuffer)) {
        pcmBufferToUse = Buffer.from(Int16Array.from(pcmBuffer).buffer);
      } else if (pcmBuffer && pcmBuffer.buffer) {
        // Try to use underlying buffer if present
        pcmBufferToUse = Buffer.from(pcmBuffer.buffer, pcmBuffer.byteOffset || 0, pcmBuffer.byteLength || pcmBuffer.length * 2);
      } else {
        throw new Error(`Cannot convert to Buffer. Type: ${typeof pcmBuffer}, constructor: ${pcmBuffer?.constructor?.name}`);
      }
    }
    
    // Log first conversion for debugging
    if (audioFrameCount === 0) {
      console.log("🔄 Converting PCM to mulaw:");
      console.log("  Buffer length:", pcmBufferToUse.length, "bytes");
      console.log("  Sample rate:", sampleRate);
      console.log("  Samples:", pcmBufferToUse.length / 2);
    }

    // Convert PCM to mulaw (Twilio expects 8kHz mulaw)
    // FFmpeg will handle high-quality resampling from input rate to 8kHz
    const mulaw = await pcmToMulaw(pcmBufferToUse, sampleRate || 48000);
    const payload = mulaw.toString("base64");

    // Send to Twilio via WebSocket
    const message = {
      event: "media",
      streamSid: twilioWsConnection.streamSid,
      media: {
        payload: payload
      }
    };

    twilioWsConnection.send(JSON.stringify(message));

    // Log every 50 frames to avoid spam (about once per second at 50fps)
    audioFrameCount++;
    if (audioFrameCount % 50 === 0) {
      console.log("📤 Sent audio frame to Twilio (#" + audioFrameCount + ")");
    }
  } catch (error) {
    console.error("Error sending audio to Twilio:", error.message);
  }
}

async function connectLiveKit(wsConnection, agentId) {
  console.log("🔌 connectLiveKit called");
  console.log("  Agent ID:", agentId || "(not provided)");
  
  // Store WebSocket connection for sending audio back
  twilioWsConnection = wsConnection;
  if (wsConnection.streamSid) {
    twilioWsConnection.streamSid = wsConnection.streamSid;
  }
  
  // Always create a fresh connection for each call to ensure clean state
  // Disconnect existing room if any
  if (lkRoom) {
    console.log("⚠️  Disconnecting existing room before creating new connection...");
    try {
      await lkRoom.disconnect();
    } catch (e) {
      console.warn("  Warning: Error disconnecting room:", e.message);
    }
    lkRoom = null;
    lkAudioSource = null;
    eventHandlersSetup = false;
  }
  
  console.log("🆕 Creating new LiveKit connection...");

  try {
    const livekitUrl = process.env.LIVEKIT_WS_URL;
    if (!livekitUrl) {
      throw new Error("LIVEKIT_WS_URL environment variable is not set");
    }
    
    // Generate unique room name with timestamp
    const roomName = `call_assistant_${Date.now()}`;
    
    const token = createToken(process.env.BRIDGE_IDENTITY || "twilio_bridge", roomName, agentId);
    console.log("Connecting to LiveKit at:", livekitUrl);
    console.log("Room name:", roomName);
    console.log("Agent ID:", agentId || "(not provided)");
    
    lkRoom = new Room();
    
    // Set up event listeners BEFORE connecting (recommended by LiveKit)
    setupLiveKitEventHandlers();
    
    // Connect with autoSubscribe enabled (default, but make explicit)
    await lkRoom.connect(livekitUrl, token, {
      autoSubscribe: true // Enable automatic subscription to all tracks
    });
    const roomSid = await lkRoom.getSid();
    console.log("✅ Connected to LiveKit room:", roomSid);

    // Check existing participants immediately after connecting
    console.log("🔍 Checking existing remote participants...");
    const existingParticipants = Array.from(lkRoom.remoteParticipants.values());
    console.log("Found", existingParticipants.length, "existing remote participant(s)");
    for (const participant of existingParticipants) {
      console.log("  - Participant:", participant.identity);
      subscribeToParticipantTracks(participant);
    }

    // AudioSource constructor takes: (sampleRate, numChannels, queueSize)
    // Use 8kHz to match Twilio's mulaw sample rate and avoid resampling issues
    console.log("🎙️  Creating AudioSource for sending caller audio to LiveKit...");
    console.log("  Sample rate: 8000 Hz (matches Twilio mulaw rate)");
    console.log("  Channels: 1 (mono)");
    lkAudioSource = new AudioSource(8000, 1);
    
    // Wait for AudioSource to be ready with timeout
    console.log("⏳ Waiting for AudioSource to be ready...");
    try {
      // Wait for AudioSource promise with a 5-second timeout
      await Promise.race([
        lkAudioSource.promise,
        new Promise((_, reject) => setTimeout(() => reject(new Error("AudioSource.promise timeout after 5 seconds")), 5000))
      ]);
      console.log("✅ AudioSource is ready - can now receive audio from Twilio");
    } catch (error) {
      console.error("❌ Error waiting for AudioSource:", error.message);
      console.error("   AudioSource state:", {
        hasPromise: !!lkAudioSource.promise,
        sampleRate: lkAudioSource.sampleRate,
        numChannels: lkAudioSource.numChannels
      });
      // Continue anyway - AudioSource might work even if promise doesn't resolve
      console.log("⚠️  Continuing with track publication anyway...");
    }
    
    const localTrack = LocalAudioTrack.createAudioTrack("caller_audio", lkAudioSource);
    
    // Publish track - provide source option (required by LiveKit)
    console.log("📤 Publishing audio track to LiveKit room...");
    
    try {
      // Set up a promise to wait for LocalTrackPublished event
      let publicationCompleted = false;
      let publishedTrackSid = null;
      let publishedTrackName = null;
      
      const publishPromise = new Promise((resolve) => {
        const timeout = setTimeout(() => {
          console.log("⏱️  Timeout waiting for LocalTrackPublished event (continuing anyway)");
          resolve(false);
        }, 3000);
        
        // Listen for LocalTrackPublished event
        const onLocalTrackPublished = (publication) => {
          if (publication.track === localTrack || publication.trackName === localTrack.name) {
            clearTimeout(timeout);
            publishedTrackSid = publication.trackSid;
            publishedTrackName = publication.trackName;
            publicationCompleted = true;
            console.log("✅ Received LocalTrackPublished event - track fully published");
            console.log("   Track SID:", publishedTrackSid);
            console.log("   Track Name:", publishedTrackName);
            lkRoom.off(RoomEvent.LocalTrackPublished, onLocalTrackPublished);
            resolve(true);
          }
        };
        
        lkRoom.on(RoomEvent.LocalTrackPublished, onLocalTrackPublished);
      });
      
      // Publish track with explicit options to ensure proper registration
      // CRITICAL: Use TrackSource.SOURCE_MICROPHONE (value 2) not 1!
      // The agent only accepts tracks with SOURCE_MICROPHONE
      const publication = await lkRoom.localParticipant.publishTrack(localTrack, {
        source: TrackSource.SOURCE_MICROPHONE, // This is 2, not 1!
        name: "caller_audio" // Explicitly set track name
      });
      
      console.log("📡 Track publish request sent, waiting for confirmation...");
      
      // Wait for LocalTrackPublished event or timeout
      await publishPromise;
      
      // Also check the publication object directly
      let trackSid = publishedTrackSid || publication.trackSid;
      let trackName = publishedTrackName || publication.trackName || localTrack.name || 'caller_audio';
      
      // CRITICAL: Wait for track SID to be assigned (not pending)
      // The agent can't subscribe to tracks with pending SIDs
      console.log("⏳ Waiting for track SID to be assigned...");
      let attempts = 0;
      const maxAttempts = 20; // Wait up to 2 seconds (20 * 100ms)
      
      while (!trackSid && attempts < maxAttempts) {
        await new Promise(resolve => setTimeout(resolve, 100));
        attempts++;
        
        // Re-check publication object
        const currentPub = publication.trackSid ? publication : 
          Array.from(lkRoom.localParticipant.trackPublications.values()).find(
            p => p.track === localTrack || p.trackName === trackName || p.track?.name === trackName
          );
        
        if (currentPub) {
          trackSid = currentPub.trackSid || null;
          trackName = currentPub.trackName || currentPub.track?.name || trackName;
        }
        
        if (trackSid) {
          console.log(`✅ Track SID assigned after ${attempts * 100}ms: ${trackSid}`);
          break;
        }
      }
      
      if (!trackSid) {
        console.warn("⚠️  Track SID still not assigned after waiting, but continuing...");
        console.warn("   The agent might not be able to subscribe to this track");
      }
      
      console.log("═══════════════════════════════════════════");
      if (trackSid) {
        console.log("✅ Published audio track to LiveKit room");
        console.log("   Track SID:", trackSid);
        console.log("   Track Name:", trackName);
      } else {
        console.log("⚠️  Track published but SID not yet assigned");
        console.log("   Track Name:", trackName);
        console.log("   LiveKit may assign SID asynchronously");
        console.log("   ⚠️  WARNING: Agent may not be able to subscribe to this track!");
      }
      
      console.log("   Track Kind:", publication.kind === TrackKind.KIND_AUDIO ? 'audio' : 'other');
      console.log("   Muted:", publication.isMuted);
      
      // Verify the published track details from trackPublications map
      const localTracks = Array.from(lkRoom.localParticipant.trackPublications.values());
      console.log("   📋 Total published tracks:", localTracks.length);
      for (const pub of localTracks) {
        const sid = pub.trackSid || 'pending';
        const name = pub.trackName || pub.track?.name || 'unnamed';
        console.log(`     - Track: ${name} (SID: ${sid})`);
      }
      
      // Check if agent is already in room
      const remoteParticipants = Array.from(lkRoom.remoteParticipants.values());
      console.log("   👥 Remote participants at publish time:", remoteParticipants.length);
      for (const participant of remoteParticipants) {
        console.log(`     - ${participant.identity} is in the room`);
        console.log(`       Agent should receive TrackPublished event for our track`);
        console.log(`       Track SID: ${trackSid || 'pending'}, Track Name: ${trackName}`);
        if (!trackSid) {
          console.warn(`       ⚠️  WARNING: Track has no SID - agent may not receive TrackPublished event!`);
          console.warn(`       ⚠️  The agent will not be able to subscribe to this track until SID is assigned!`);
        } else {
          console.log(`       ✅ Track is fully registered and agent can subscribe`);
        }
      }
      
      console.log("   ✅ Audio track is now published and should be visible to all participants");
      console.log("═══════════════════════════════════════════");
      
      // IMPORTANT: Mark track as published even if SID is pending
      // LiveKit may assign SID asynchronously after audio starts flowing
      // The track might work even without an immediate SID
      trackPublished = true;
      
      if (trackSid) {
        console.log("🎯 Track publication complete - ready to send audio to LiveKit");
        console.log(`   ✅ Track has valid SID: ${trackSid}`);
        console.log(`   ✅ Agent can now subscribe and receive audio`);
      } else {
        console.log("⚠️  Track published but SID not yet assigned");
        console.log("   LiveKit may assign SID asynchronously after audio starts");
        console.log("   ✅ Enabling audio sending - track should work even with pending SID");
        console.log("   ⚠️  If agent still doesn't receive audio, SID assignment may be required");
        
        // Set up a listener to log when SID is finally assigned
        const sidCheckInterval = setInterval(() => {
          const currentPub = Array.from(lkRoom.localParticipant.trackPublications.values()).find(
            p => p.track === localTrack || p.trackName === trackName || p.track?.name === trackName
          );
          if (currentPub && currentPub.trackSid) {
            clearInterval(sidCheckInterval);
            console.log("═══════════════════════════════════════════");
            console.log("✅ Track SID finally assigned:", currentPub.trackSid);
            console.log("   Track Name:", currentPub.trackName || trackName);
            console.log("   ✅ Track is now fully registered");
            console.log("═══════════════════════════════════════════");
          }
        }, 100);
        
        // Clear interval after 30 seconds
        setTimeout(() => {
          clearInterval(sidCheckInterval);
        }, 30000);
      }
    } catch (publishError) {
      console.error("❌ Error publishing track:", publishError.message);
      console.error("   Full error:", publishError);
      throw publishError;
    }
    console.log("📢 Bridge is now in room - agent should auto-join soon...");

    // Log all room event types we're listening to
    console.log("👂 Listening for Room events:");
    console.log("  - ParticipantConnected");
    console.log("  - TrackPublished");
    console.log("  - TrackSubscribed");
    
    // Log room details
    console.log("═══════════════════════════════════════════");
    console.log("📋 ROOM DETAILS:");
    console.log("  Room SID:", roomSid);
    console.log("  Room Name:", roomName);
    console.log("  Local participant identity:", lkRoom.localParticipant.identity);
    console.log("  Remote participants:", lkRoom.remoteParticipants.size);
    console.log("═══════════════════════════════════════════");
    console.log("⚠️  IMPORTANT: Your agent MUST connect to room:", roomName);
    console.log("═══════════════════════════════════════════");
    
    // Set up periodic check for participants (every 2 seconds for 30 seconds)
    // Agent should auto-join, but it might take a few seconds
    let checkCount = 0;
    const participantCheckInterval = setInterval(() => {
      checkCount++;
      const remoteCount = lkRoom.remoteParticipants.size;
      console.log(`🔍 [${checkCount * 2}s] Checking room state - Remote participants: ${remoteCount}`);
      
        if (remoteCount > 0) {
          console.log("  ✅ AGENT(S) FOUND IN ROOM!");
          console.log("  Participants in room:");
          for (const participant of lkRoom.remoteParticipants.values()) {
            console.log(`    - ${participant.identity} (tracks: ${participant.trackPublications.size})`);
            // Subscribe to this participant's tracks if not already done
            subscribeToParticipantTracks(participant);
            
            // Also check if tracks are already subscribed and handle them
            for (const [trackSid, publication] of participant.trackPublications.entries()) {
              if (publication.kind === TrackKind.KIND_AUDIO && publication.isSubscribed && publication.track) {
                console.log(`  🎧 Found subscribed audio track ${trackSid}, setting up handler...`);
                handleRemoteAudioTrack(publication.track);
              }
            }
          }
        } else {
        console.log("  ⏳ Still waiting for agent to join...");
        if (checkCount === 5) {
          console.log("  ⚠️  WARNING: No agent after 10 seconds. Is your agent server running?");
        }
        if (checkCount === 10) {
          console.log("  ⚠️  WARNING: No agent after 20 seconds. Check agent configuration.");
        }
      }
      
      if (checkCount >= 15) {
        clearInterval(participantCheckInterval);
        console.log("⏹️  Stopped periodic participant checks (waited 30 seconds)");
        if (lkRoom.remoteParticipants.size === 0) {
          console.log("❌ NO AGENT JOINED THE ROOM!");
          console.log("   Make sure:");
          console.log("   1. Your agent server is running");
          console.log("   2. Agent is configured to join room:", roomName);
          console.log("   3. Agent dispatch is enabled");
        }
      }
    }, 2000);

    return lkRoom;
  } catch (error) {
    console.error("Error in connectLiveKit:", error.message);
    console.error("Full error:", error);
    throw error;
  }
}

let eventHandlersSetup = false;

function setupLiveKitEventHandlers() {
  if (eventHandlersSetup) {
    console.log("⚠️  Event handlers already set up, skipping...");
    return;
  }
  
  console.log("🔧 Setting up LiveKit event handlers...");
  
  // Listen for remote participants joining
  lkRoom.on(RoomEvent.ParticipantConnected, (participant) => {
    console.log("👤 [EVENT] Remote participant connected:", participant.identity);
    console.log("  Participant metadata:", participant.metadata);
    subscribeToParticipantTracks(participant);
  });

  // Listen for remote participants disconnecting
  lkRoom.on(RoomEvent.ParticipantDisconnected, (participant) => {
    console.log("👋 [EVENT] Remote participant disconnected:", participant.identity);
  });

  // Listen for remote tracks being published
  lkRoom.on(RoomEvent.TrackPublished, (publication, participant) => {
    console.log("🎵 [EVENT] Track published:", publication.trackName, "by", participant.identity);
    console.log("  Track kind:", publication.kind, "(Audio =", TrackKind.KIND_AUDIO, ")");
    if (publication.kind === TrackKind.KIND_AUDIO) {
      subscribeToRemoteAudioTrack(publication);
    }
  });

  // Listen for track subscriptions - THIS IS WHERE WE GET AUDIO FROM THE AGENT
  lkRoom.on(RoomEvent.TrackSubscribed, (track, publication, participant) => {
    console.log("═══════════════════════════════════════════");
    console.log("✅ [EVENT] Track subscribed event received!");
    console.log("  Track name:", track.name);
    console.log("  Track kind:", track.kind, "(Audio =", TrackKind.KIND_AUDIO, ")");
    console.log("  From participant:", participant.identity);
    console.log("  Publication trackName:", publication.trackName);
    console.log("═══════════════════════════════════════════");
    
    if (track.kind === TrackKind.KIND_AUDIO) {
      console.log("  🎧 Setting up audio track handler for agent audio...");
      handleRemoteAudioTrack(track);
    } else {
      console.log("  ⏭️  Skipping non-audio track");
    }
  });

  // Listen for track subscription failures
  lkRoom.on(RoomEvent.TrackSubscriptionFailed, (trackSid, error, participant) => {
    console.error("❌ [EVENT] Track subscription failed:", trackSid, "from", participant.identity);
    console.error("  Error:", error);
  });

  eventHandlersSetup = true;
  console.log("✅ Event handlers registered");
}

function subscribeToParticipantTracks(participant) {
  console.log("🔍 Checking tracks for participant:", participant.identity);
  console.log("  Total track publications:", participant.trackPublications.size);
  
  // Subscribe to all audio tracks from this participant
  for (const [trackSid, publication] of participant.trackPublications.entries()) {
    const trackName = publication.trackName || publication.trackSid || trackSid;
    console.log("  Track SID:", trackSid);
    console.log("  Track Name:", trackName);
    console.log("  Track Kind:", publication.kind, "(Audio =", TrackKind.KIND_AUDIO, ")");
    console.log("  Already Subscribed:", publication.isSubscribed);
    console.log("  Track available:", !!publication.track);
    console.log("  Publication type:", publication.constructor.name);
    
    if (publication.kind === TrackKind.KIND_AUDIO) {
      // Subscribe if not already subscribed
      if (!publication.isSubscribed) {
        console.log("  ⬆️  Subscribing to audio track:", trackName);
        try {
          publication.setSubscribed(true);
          console.log("  ✅ Subscription request sent");
        } catch (error) {
          console.error("  ❌ Error subscribing to track:", error.message);
        }
      }
      
      // Handle track if it's already available and subscribed
      // Also wait a bit for the subscription to complete
      if (publication.isSubscribed && publication.track) {
        console.log("  ✅ Track is available and subscribed, setting up handler immediately...");
        handleRemoteAudioTrack(publication.track);
      } else {
        console.log("  ⏳ Track subscription pending...");
        // Wait a moment for subscription to complete, then check again
        setTimeout(() => {
          if (publication.isSubscribed && publication.track) {
            console.log("  ✅ Track became available after subscription, setting up handler...");
            handleRemoteAudioTrack(publication.track);
          } else {
            console.log("  ⏳ Still waiting for track subscription...");
          }
        }, 1000);
        console.log("  ⏳ Will also handle when TrackSubscribed event fires");
      }
    }
  }
}

function subscribeToRemoteAudioTrack(publication) {
  // Subscribe to the track if it's audio
  if (publication.kind === TrackKind.KIND_AUDIO && !publication.isSubscribed) {
    console.log("⬆️  Subscribing to audio track:", publication.trackName || publication.trackSid || "unknown");
    try {
      publication.setSubscribed(true);
      console.log("  ✅ Subscription requested");
      
      // Check if track becomes available immediately
      setTimeout(() => {
        if (publication.isSubscribed && publication.track) {
          console.log("  ✅ Track became available after subscription!");
          handleRemoteAudioTrack(publication.track);
        }
      }, 500);
    } catch (error) {
      console.error("  ❌ Error subscribing:", error.message);
    }
  } else if (publication.kind === TrackKind.KIND_AUDIO && publication.isSubscribed && publication.track) {
    // Already subscribed, handle immediately
    console.log("  ✅ Track already subscribed, handling immediately");
    handleRemoteAudioTrack(publication.track);
  }
}

function handleRemoteAudioTrack(track) {
  console.log("🎧 Setting up remote audio track handler:", track.name);
  console.log("Track type:", track.constructor.name);
  
  try {
    // Create an AudioStream from the RemoteAudioTrack
    // Get high-quality audio (48kHz or native rate) and let FFmpeg handle resampling properly
    console.log("📡 Creating AudioStream from track (requesting high-quality audio)...");
    // Request 48kHz mono from LiveKit for best quality, then resample to 8kHz in FFmpeg
    const audioStream = new AudioStream(track, 48000, 1);
    
    console.log("✅ AudioStream created successfully");
    console.log("📥 Starting to read audio frames from stream...");
    
    // Read audio frames from the stream
    const reader = audioStream.getReader();
    
    async function readAudioFrames() {
      try {
        while (true) {
          const { done, value } = await reader.read();
          
          if (done) {
            console.log("📴 Audio stream ended");
            break;
          }
          
          if (value) {
            // value should be an AudioFrame object with data
            await processAudioFrame(value);
          }
        }
      } catch (error) {
        console.error("❌ Error reading audio frames:", error.message);
      } finally {
        reader.releaseLock();
      }
    }
    
    // Start reading frames
    readAudioFrames();
    
    console.log("✅ Audio frame reader started");
    
  } catch (error) {
    console.error("❌ Error setting up remote track handler:", error.message);
    console.error("Error details:", error);
  }
}

async function processAudioFrame(frame) {
  try {
    receivedFrameCount++;
    
    // Log first frame details to debug
    if (receivedFrameCount === 1) {
      console.log(`📦 Received audio frame #1:`);
      console.log("  Frame type:", frame?.constructor?.name);
      console.log("  Sample rate:", frame?.sampleRate);
      console.log("  Channels:", frame?.channels);
      console.log("  Samples per channel:", frame?.samplesPerChannel);
      console.log("  Data type:", frame?.data?.constructor?.name);
      console.log("  Data length:", frame?.data?.length);
      console.log("  Is Int16Array:", frame?.data instanceof Int16Array);
      console.log("  Is Float32Array:", frame?.data instanceof Float32Array);
      console.log("  Is Buffer:", Buffer.isBuffer(frame?.data));
    }
    
    // frame should be an AudioFrame object with a 'data' property containing PCM16 audio
    if (frame && frame.data) {
      let pcmBuffer = null;
      // We request 48kHz from AudioStream; use the actual frame rate or default to 48000
      const sampleRate = frame.sampleRate || 48000;
      
      // Convert frame.data to a proper Buffer for ffmpeg
      if (frame.data instanceof Int16Array) {
        // Int16Array (16-bit PCM) - convert to Buffer
        pcmBuffer = Buffer.from(frame.data.buffer, frame.data.byteOffset, frame.data.byteLength);
      } else if (frame.data instanceof Float32Array) {
        // Float32Array - convert to Int16Array first, then Buffer
        const int16Data = new Int16Array(frame.data.length);
        for (let i = 0; i < frame.data.length; i++) {
          // Convert float (-1.0 to 1.0) to int16 (-32768 to 32767)
          int16Data[i] = Math.max(-32768, Math.min(32767, Math.round(frame.data[i] * 32768)));
        }
        pcmBuffer = Buffer.from(int16Data.buffer);
      } else if (Buffer.isBuffer(frame.data)) {
        // Already a Buffer
        pcmBuffer = frame.data;
      } else if (frame.data.buffer) {
        // Has an underlying ArrayBuffer
        pcmBuffer = Buffer.from(frame.data.buffer, frame.data.byteOffset || 0, frame.data.byteLength || frame.data.length * 2);
      }
      
      if (pcmBuffer && pcmBuffer.length > 0) {
        // Batch frames together for more efficient conversion
        // Small frames (10ms) cause FFmpeg issues, so batch to ~200ms chunks
        audioFrameBuffer = Buffer.concat([audioFrameBuffer, pcmBuffer]);
        
        if (receivedFrameCount <= 3) {
          console.log(`📊 Frame batching: buffer=${audioFrameBuffer.length} bytes, target=${TARGET_BUFFER_SIZE} bytes`);
        }
        
        // Send when we have enough data (~200ms worth at 48kHz = 9600 samples = 19200 bytes)
        if (audioFrameBuffer.length >= TARGET_BUFFER_SIZE) {
          const bufferToSend = audioFrameBuffer;
          audioFrameBuffer = Buffer.alloc(0); // Reset buffer
          console.log(`✅ Sending batched audio: ${bufferToSend.length} bytes (${bufferToSend.length / 2} samples)`);
          await sendAudioToTwilio(bufferToSend, sampleRate);
        }
      } else {
        if (receivedFrameCount <= 3) {
          console.warn("⚠️  Could not convert frame.data to PCM buffer");
          console.warn("  Data type:", frame.data?.constructor?.name);
        }
      }
    }
  } catch (error) {
    console.error("Error processing audio frame:", error.message);
    if (receivedFrameCount <= 3) {
      console.error("  Stack:", error.stack?.split('\n').slice(0, 3).join('\n'));
    }
  }
}

const app = express();

// Body parsing middleware for Twilio POST requests
app.use(express.urlencoded({ extended: true }));
app.use(express.json());

// Request logging middleware
app.use((req, res, next) => {
  console.log(`${new Date().toISOString()} - ${req.method} ${req.path}`);
  next();
});

app.get("/health", (req, res) => {
  res.json({ status: "ok", port: PORT, wsPath: TWILIO_WS_PATH });
});

app.get("/call", async (req, res) => {
  try {
    // Get number and agentId from query parameters
    const number = req.query.number;
    const agentId = req.query.agentId;
    
    if (!number) {
      return res.status(400).json({ 
        error: "Missing required query parameter: number",
        example: "/call?number=+1234567890&agentId=agent123"
      });
    }

    if (!agentId) {
      return res.status(400).json({ 
        error: "Missing required query parameter: agentId",
        example: "/call?number=+1234567890&agentId=agent123"
      });
    }

    if (!twilioClient) {
      return res.status(500).json({ 
        error: "Twilio client not configured. Please set TWILIO_SID and TWILIO_AUTH_TOKEN environment variables."
      });
    }

    // Determine the public host from environment or request headers
    let host = PUBLIC_HOST;
    if (!host) {
      return res.status(500).json({ 
        error: "Missing PUBLIC_HOST environment variable."
      });
    }

    // Construct TwiML URL with agentId
    const twimlUrl = `${host}/twiml?agentId=${encodeURIComponent(agentId)}`;

    console.log("=== Making Outbound Call ===");
    console.log("To:", number);
    console.log("From:", TWILIO_FROM_NUMBER);
    console.log("Agent ID:", agentId);
    console.log("TwiML URL:", twimlUrl);
    console.log("===========================");

    // Make the call
    const call = await twilioClient.calls.create({
      to: number,
      from: TWILIO_FROM_NUMBER,
      url: twimlUrl
    });

    res.json({ 
      success: true,
      callSid: call.sid,
      status: call.status,
      to: number,
      from: TWILIO_FROM_NUMBER,
      agentId: agentId,
      twimlUrl: twimlUrl
    });
  } catch (error) {
    console.error("Error making call:", error);
    res.status(500).json({ 
      error: "Failed to make call",
      message: error.message
    });
  }
});

app.all("/twiml", (req, res) => {
  // Extract agentId from query parameters
  const agentId = req.query.agentId;
  console.log("AgentId from query:", agentId);
  
  // Extract CallSid from Twilio request (can be in query params or body)
  // Twilio sends CallSid as a query parameter in GET requests or in body for POST
  const callSid = req.query.CallSid || req.body?.CallSid;
  
  console.log("=== Twiml Request Debug ===");
  console.log("Method:", req.method);
  console.log("Query params:", JSON.stringify(req.query));
  console.log("Body:", JSON.stringify(req.body));
  console.log("CallSid found:", callSid);
  console.log("AgentId from query:", agentId);
  console.log("===========================");
  
  // Store agentId with CallSid for later retrieval when WebSocket connects
  if (callSid && agentId) {
    callAgentMap.set(callSid, agentId);
    console.log("💾 Stored agentId for CallSid:", callSid, "->", agentId);
  }
  
  // Determine the public host from environment or request headers
  let host = PUBLIC_HOST;
  if (!host) {
    // Try to infer from request
    const protocol = req.headers['x-forwarded-proto'] || (req.secure ? 'https' : 'http');
    const forwardedHost = req.headers['x-forwarded-host'] || req.headers.host;
    if (forwardedHost) {
      host = `${protocol}://${forwardedHost}`;
    }
  }
  
  // Convert http/https to ws/wss for WebSocket URL
  const wsProtocol = host.startsWith('https') ? 'wss:' : 'ws';
  const streamUrl = host.replace(/^https?:/, wsProtocol) + TWILIO_WS_PATH;
  
  console.log("=== Twiml Request ===");
  console.log("CallSid:", callSid || "(not provided)");
  console.log("Agent ID:", agentId || "(not provided)");
  console.log("PUBLIC_HOST env:", PUBLIC_HOST || "(not set)");
  console.log("Generated stream URL:", streamUrl);
  console.log("===================");
  
  const twiml = `<?xml version="1.0" encoding="UTF-8"?><Response><Connect><Stream url="${streamUrl}"/></Connect></Response>`;
  res.type("text/xml").send(twiml);
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server, path: TWILIO_WS_PATH });

// WebSocket server error handling
wss.on("error", (error) => {
  console.error("WebSocket Server Error:", error);
});

wss.on("listening", () => {
  console.log(`WebSocket server listening on path: ${TWILIO_WS_PATH}`);
});

const connections = new Set();

wss.on("connection", (ws, req) => {
  console.log("Twilio WSS connected");
  console.log("Connection from:", req.headers.origin || req.headers.host);
  
  const conn = { ws, streamSid: null, agentId: null, callSid: null };
  connections.add(conn);

  // WebSocket connection error handling
  ws.on("error", (error) => {
    console.error("WebSocket Connection Error:", error.message);
  });

  ws.on("message", async (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      
      // Remove verbose logging - only log important events
      if (msg.event !== "media") {
        console.log("📨 Received event:", msg.event);
      }
      
      if (msg.event === "start") {
        conn.streamSid = msg.streamSid;
        // Store streamSid on the WebSocket connection for sending audio back
        ws.streamSid = msg.streamSid;
        
        // Log full start message to see structure
        console.log("📋 Full start event message:", JSON.stringify(msg, null, 2));
        
        // Extract CallSid from the start event message
        // Twilio sends callSid in msg.start.callSid
        const callSid = msg.start?.callSid || msg.callSid;
        conn.callSid = callSid;
        
        // Retrieve agentId from the map using CallSid
        const agentId = callSid ? callAgentMap.get(callSid) : null;
        conn.agentId = agentId;
        
        console.log("═══════════════════════════════════════════");
        console.log("📞 STREAM STARTED");
        console.log("  Stream SID:", msg.streamSid);
        console.log("  Call SID:", callSid || "(not provided)");
        console.log("  Agent ID:", agentId || "(not found in map)");
        console.log("  Current lkRoom:", lkRoom ? "EXISTS" : "NULL");
        console.log("  LIVEKIT_WS_URL:", process.env.LIVEKIT_WS_URL || "NOT SET!");
        if (callSid && !agentId) {
          console.warn("  ⚠️  WARNING: CallSid found but agentId not in map!");
          console.warn("     Available CallSids in map:", Array.from(callAgentMap.keys()));
        }
        console.log("═══════════════════════════════════════════");
        
        try {
          console.log("🚀 Calling connectLiveKit()...");
          const result = await connectLiveKit(ws, agentId);
          console.log("✅ connectLiveKit() returned successfully");
          console.log("  Result:", result ? "Room object" : "undefined/null");
        } catch (error) {
          console.error("═══════════════════════════════════════════");
          console.error("❌ ERROR IN connectLiveKit():");
          console.error("  Message:", error.message);
          console.error("  Name:", error.name);
          if (error.stack) {
            console.error("  Stack:", error.stack.split('\n').slice(0, 5).join('\n'));
          }
          console.error("═══════════════════════════════════════════");
        }
      }

      if (msg.event === "media") {
        try {
          // Skip if LiveKit is not connected yet
          if (!lkAudioSource) {
            if (incomingMediaCount === 0) {
              console.warn("⚠️  Received media from Twilio but LiveKit AudioSource not ready yet");
              console.warn("  This might mean LiveKit hasn't connected yet. Check if connectLiveKit was called.");
            }
            return;
          }

          if (!msg.media || !msg.media.payload) {
            return; // Skip empty media packets
          }

          const mulaw = Buffer.from(msg.media.payload, "base64");
          
          // Skip if buffer is too small (likely invalid)
          if (mulaw.length === 0) {
            return;
          }

          // Log first few media packets for debugging
          if (incomingMediaCount === 0) {
            console.log("═══════════════════════════════════════════");
            console.log("🎤 Received first audio packet from Twilio:");
            console.log("  Mulaw length:", mulaw.length, "bytes");
            console.log("  AudioSource ready:", !!lkAudioSource);
            console.log("  Room connected:", !!lkRoom);
            if (lkRoom) {
              const localTracks = Array.from(lkRoom.localParticipant.trackPublications.values());
              console.log("  Published tracks:", localTracks.length);
              for (const pub of localTracks) {
                console.log(`    - ${pub.trackName || 'unnamed'} (SID: ${pub.trackSid || 'pending'})`);
              }
            }
            console.log("  Will batch packets until we have ~200ms of audio before converting");
            console.log("═══════════════════════════════════════════");
          }

          incomingMediaCount++;
          
          // Batch mulaw packets together for more efficient conversion
          // Small packets cause FFmpeg errors, so accumulate until we have enough data
          incomingMulawBuffer = Buffer.concat([incomingMulawBuffer, mulaw]);
          
          if (incomingMediaCount <= 3) {
            console.log(`📊 Mulaw batching: buffer=${incomingMulawBuffer.length} bytes, target=${INCOMING_MULAW_TARGET_SIZE} bytes`);
          }
          
          // Convert when we have enough data (~200ms at 8kHz = 1600 bytes of mulaw)
          if (incomingMulawBuffer.length >= INCOMING_MULAW_TARGET_SIZE) {
            const mulawToConvert = incomingMulawBuffer;
            incomingMulawBuffer = Buffer.alloc(0); // Reset buffer
            
            try {
              if (incomingMediaCount <= 15) {
                console.log("🔄 Converting mulaw batch:", mulawToConvert.length, "bytes");
              }
              const pcm = await mulawToPcm(mulawToConvert, 8000);
              if (incomingMediaCount <= 15) {
                console.log("✅ Conversion successful, PCM:", pcm.length, "bytes");
              }
              const samples = pcm.length / 2;

              // Only send audio if we have a published track
              const hasPublishedTrack = trackPublished && lkRoom && lkRoom.localParticipant.trackPublications.size > 0;
              
              if (!hasPublishedTrack && incomingMediaCount <= 10) {
                console.warn(`⚠️  Cannot send audio to LiveKit: track not published yet (received ${incomingMediaCount} packets so far)`);
                console.warn(`   trackPublished flag: ${trackPublished}`);
                console.warn(`   Published tracks: ${lkRoom ? lkRoom.localParticipant.trackPublications.size : 0}`);
                console.warn(`   AudioSource ready: ${!!lkAudioSource}`);
              }
              
              if (samples > 0 && lkAudioSource && hasPublishedTrack) {
                // AudioSource.captureFrame requires Int16Array, not Buffer
                // Create a new Int16Array copy from the Buffer to ensure proper format
                let pcmArray;
                if (pcm instanceof Int16Array) {
                  pcmArray = pcm;
                } else if (pcm instanceof Buffer) {
                  // Create a new Int16Array by copying data from Buffer
                  // This ensures proper memory alignment and format
                  pcmArray = new Int16Array(samples);
                  for (let i = 0; i < samples; i++) {
                    pcmArray[i] = pcm.readInt16LE(i * 2);
                  }
                } else {
                  throw new Error(`Unexpected PCM data type: ${pcm.constructor.name}`);
                }
                
                // Create AudioFrame object (required by LiveKit)
                // AudioFrame constructor: (data, sampleRate, channels, samplesPerChannel)
                const audioFrame = new AudioFrame(
                  pcmArray,        // data: Int16Array
                  8000,            // sampleRate
                  1,               // channels
                  samples          // samplesPerChannel
                );
                
                try {
                  await lkAudioSource.captureFrame(audioFrame);
                  
                  // Log first few successful captures with detailed info
                  if (incomingMediaCount <= 5) {
                    console.log("═══════════════════════════════════════════");
                    console.log("✅ Audio frame captured successfully:", samples, "samples");
                    console.log("   AudioSource state:", {
                      sampleRate: lkAudioSource.sampleRate,
                      numChannels: lkAudioSource.numChannels,
                      queueSize: lkAudioSource.queueSize
                    });
                    // Verify track is still published
                    if (lkRoom) {
                      const localTracks = Array.from(lkRoom.localParticipant.trackPublications.values());
                      console.log("   Published tracks:", localTracks.length);
                      for (const pub of localTracks) {
                        const sid = pub.trackSid || 'pending';
                        const name = pub.trackName || 'unnamed';
                        console.log(`     - Track: ${name} (SID: ${sid})`);
                      }
                      // Check if agent is subscribed
                      const remoteParticipants = Array.from(lkRoom.remoteParticipants.values());
                      console.log("   Remote participants:", remoteParticipants.length);
                      for (const participant of remoteParticipants) {
                        console.log(`     - ${participant.identity} has ${participant.trackPublications.size} track publications`);
                      }
                    }
                    console.log("═══════════════════════════════════════════");
                  }
                  
                  // Log every 50 packets to verify continuous audio flow
                  if (incomingMediaCount % 50 === 0) {
                    console.log(`🎤 Captured ${incomingMediaCount} audio frames (caller → agent)`);
                  }
                } catch (captureError) {
                  // Check if this is an InvalidState error (track might be disconnected)
                  if (captureError.message && captureError.message.includes("InvalidState")) {
                    console.error("❌ AudioSource is in invalid state - track may be disconnected");
                    console.error("  This might mean the track was unpublished or the connection was lost");
                    console.error("  Error:", captureError.message);
                    
                    // Verify track is still published
                    if (lkRoom) {
                      const localTracks = Array.from(lkRoom.localParticipant.trackPublications.values());
                      console.error("  Currently published tracks:", localTracks.length);
                      if (localTracks.length === 0) {
                        console.error("  ⚠️  NO TRACKS PUBLISHED! Audio cannot be sent.");
                      }
                    }
                  } else {
                    console.error("❌ Error capturing audio frame:", captureError.message);
                    console.error("  Error details:", captureError);
                    console.error("  Frame info:", {
                      samples,
                      sampleRate: 8000,
                      channels: 1,
                      dataLength: audioFrame.data?.length || 0
                    });
                  }
                }
                
                if (incomingMediaCount <= 15) { // Log first 3 batches (15 packets)
                  console.log("✅ Successfully sent batched audio to LiveKit:");
                  console.log("  Mulaw batch size:", mulawToConvert.length, "bytes");
                  console.log("  PCM output size:", pcm.length, "bytes");
                  console.log("  Samples:", samples);
                }
                
                // Log every 100 packets (about every 2 seconds at 8kHz)
                if (incomingMediaCount % 100 === 0) {
                  console.log(`📤 Processed ${incomingMediaCount} mulaw packets, sent to LiveKit (caller → agent)`);
                }
              } else if (incomingMediaCount <= 10) {
                const hasPublishedTrack = lkRoom && lkRoom.localParticipant.trackPublications.size > 0;
                console.warn("⚠️  Cannot send audio:");
                console.warn(`   samples=${samples}, audioSource=${!!lkAudioSource}, hasPublishedTrack=${hasPublishedTrack}`);
                console.warn(`   Published tracks: ${lkRoom ? lkRoom.localParticipant.trackPublications.size : 0}`);
              }
            } catch (conversionError) {
              console.error("❌ Error converting mulaw batch to PCM:");
              console.error("  Error message:", conversionError.message);
              console.error("  Error name:", conversionError.name);
              console.error("  Error stack:", conversionError.stack ? conversionError.stack.substring(0, 500) : "No stack");
              console.error("  Buffer length:", mulawToConvert ? mulawToConvert.length : "unknown");
              // Continue processing even if one batch fails
            }
          }
        } catch (error) {
          // Log ALL errors now to debug the issue
          console.error("❌ Error processing media from Twilio:", error.message);
          console.error("  Error details:", error);
          if (error.stack) {
            console.error("  Stack:", error.stack.substring(0, 500));
          }
        }
      }
    } catch (error) {
      console.error("Error parsing WebSocket message:", error.message);
      console.error("Raw message:", raw.toString().substring(0, 100));
    }
  });

  ws.on("close", (code, reason) => {
    console.log("WebSocket closed:", { code, reason: reason.toString() });
    
    // Clean up: Remove agentId from map when connection closes
    if (conn.callSid) {
      callAgentMap.delete(conn.callSid);
      console.log("🧹 Cleaned up agentId mapping for CallSid:", conn.callSid);
    }
    
    connections.delete(conn);
  });
});

server.on("error", (error) => {
  console.error("HTTP Server Error:", error);
});

server.listen(PORT, () => {
  console.log("Server running at port", PORT);
  console.log(`Twilio WebSocket path: ${TWILIO_WS_PATH}`);
  console.log(`Twiml URL: http://localhost:${PORT}/twiml`);
});
