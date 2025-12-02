// server.js
const WebSocket = require("ws");
const ffmpeg = require("fluent-ffmpeg");
const ffmpegPath = require("@ffmpeg-installer/ffmpeg").path;
ffmpeg.setFfmpegPath(ffmpegPath);

const PORT = process.env.PORT || 3001;

const wss = new WebSocket.Server({ port: PORT }, () => {
  console.log(`🚀 Twilio WebSocket Media Server running on ws://0.0.0.0:${PORT}`);
});

wss.on("connection", (ws) => {
  console.log("🔗 Twilio connected");

  let streamSid = null;

  ws.on("message", async (message) => {
    const msg = JSON.parse(message);
    const event = msg.event;

    switch (event) {
      case "start":
        streamSid = msg.streamSid;
        console.log("📞 Stream started:", streamSid);
        console.log("Media Format:", msg.start.mediaFormat);
        break;

      case "media":
        const mulaw_b64 = msg.media.payload;
        const mulawBuffer = Buffer.from(mulaw_b64, "base64");

        // 🔊 Convert µ-law → PCM16 @ 16000 or 24000 Hz (LiveKit-friendly)
        convertMulawToPcm(mulawBuffer, 24000)
          .then((pcmBuffer) => {
            // TODO: send pcmBuffer to LiveKit OR to your Python agent
            // Example placeholder:
            console.log("Received PCM chunk:", pcmBuffer.length);
          })
          .catch((err) => console.error("ffmpeg decode error:", err));

        break;

      case "stop":
        console.log("⛔ Stream stopped");
        break;

      case "dtmf":
        console.log("☎️ DTMF pressed:", msg.dtmf);
        break;

      case "mark":
        console.log("Twilio mark:", msg.mark.name);
        break;

      default:
        console.log("Other event:", msg);
    }
  });

  // Optional: send audio back to caller for testing
  ws.send(JSON.stringify({
    event: "mark",
    streamSid,
    mark: { name: "server_ready" }
  }));

  ws.on("close", () => console.log("🔌 Twilio disconnected"));
});

// ---------------- FFmpeg Helpers ---------------- //

function convertMulawToPcm(mulawBuffer, outRate = 24000) {
  return new Promise((resolve, reject) => {
    let output = [];

    const command = ffmpeg()
      .input(Buffer.from(mulawBuffer))
      .inputFormat("mulaw")
      .audioFrequency(8000)
      .audioChannels(1)
      .outputOptions([
        "-f s16le",
        `-ar ${outRate}`,
        "-ac 1"
      ])
      .on("error", (err) => reject(err))
      .on("end", () => resolve(Buffer.concat(output)))
      .pipe();

    command.on("data", (chunk) => output.push(chunk));
  });
}

function convertPcmToMulaw(pcmBuffer, sampleRate = 24000) {
  return new Promise((resolve, reject) => {
    let output = [];

    const command = ffmpeg()
      .input(Buffer.from(pcmBuffer))
      .inputFormat("s16le")
      .audioFrequency(sampleRate)
      .audioChannels(1)
      .outputOptions([
        "-f mulaw",
        "-ar 8000",
        "-ac 1"
      ])
      .on("error", (err) => reject(err))
      .on("end", () => resolve(Buffer.concat(output)))
      .pipe();

    command.on("data", (chunk) => output.push(chunk));
  });
}

// Example function to send audio back to Twilio
async function sendAudioToTwilio(ws, streamSid, pcmBuffer, sampleRate = 24000) {
  const mulawRaw = await convertPcmToMulaw(pcmBuffer, sampleRate);
  const payload = mulawRaw.toString("base64");

  ws.send(JSON.stringify({
    event: "media",
    streamSid,
    media: { payload }
  }));
}

