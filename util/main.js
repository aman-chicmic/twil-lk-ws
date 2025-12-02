// Main bridge: Express app to serve TwiML + WebSocket server for Twilio Media Streams


// Setup express server for TwiML endpoint and static health
const app = express();
app.get('/', (req, res) => res.send('Twilio LiveKit Bridge running'));


app.get('/twiml', (req, res) => {
    // returns TwiML which tells Twilio to open a Stream to our WSS
    // TWILIO_WS_PATH is mounted on this server (same host)
    const streamUrl = (process.env.PUBLIC_HOST || '') + (process.env.TWILIO_WS_PATH || TWILIO_WS_PATH);
    const twiml = `<?xml version="1.0" encoding="UTF-8"?><Response><Connect><Stream url="${streamUrl}"/></Connect></Response>`;
    res.type('text/xml').send(twiml);
});


const server = http.createServer(app);


// WebSocket server handles Twilio Media Streams
const wss = new WebSocket.Server({ server, path: TWILIO_WS_PATH });


wss.on('connection', (ws, req) => {
    console.log('Twilio WebSocket connected');
    const conn = { ws, streamSid: null };
    connections.add(conn);


    ws.on('message', async (msg) => {
        try {
            const data = JSON.parse(msg.toString());
            const ev = data.event;
            if (ev === 'start') {
                conn.streamSid = data.streamSid;
                console.log('Stream started', conn.streamSid, data.start.mediaFormat);
                // Ensure LiveKit connection is established
                await connectLiveKit();
            } else if (ev === 'media') {
                const b64 = data.media.payload;
                const mulaw = Buffer.from(b64, 'base64');
                // convert to PCM and push to LiveKit audio source
                const pcm = await mulawToPcm(mulaw, 24000);
                // Create an AudioFrame-like object and capture
                // captureFrame API expects an AudioFrame object; create with required fields
                // The AudioSource.captureFrame accepts { data, sampleRate, numChannels, samplesPerChannel }
                const samplesPerChannel = pcm.length / 2; // 2 bytes per sample
                await lkAudioSource.captureFrame({ data: pcm, sampleRate: 24000, numChannels: 1, samplesPerChannel });
            } else if (ev === 'mark') {
                console.log('Mark from Twilio', data.mark);
            } else if (ev === 'stop') {
                console.log('Twilio stream stopped');
            } else if (ev === 'dtmf') {
                console.log('DTMF', data.dtmf);
            } else {
                // other events
            }
        } catch (e) {
            console.error('WS message handler error', e);
        }
    });


    ws.on('close', () => {
        console.log('Twilio WebSocket disconnected');
        connections.delete(conn);
    });
});


server.listen(PORT, () => {
    console.log(`Server listening on http://0.0.0.0:${PORT}`);
    console.log(`Twilio WS path: ${TWILIO_WS_PATH}`);
});