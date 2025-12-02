
# Twilio WebSocket -> LiveKit Bridge

This project bridges Twilio Media Streams audio into a LiveKit room and relays agent audio back to Twilio.

## Steps
1. Copy `.env.example` to `.env`
2. Fill LiveKit credentials
3. Run:
```
npm install
npm start
```
4. Expose via ngrok:
```
ngrok http 8080
```
5. Configure Twilio incoming call webhook to:
```
https://<ngrok>.ngrok.io/twiml
```
