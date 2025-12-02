const { AccessToken, VideoGrant } = require('livekit-server-sdk');
require('dotenv').config();


function createToken(identity) {
const apiKey = process.env.LIVEKIT_API_KEY;
const apiSecret = process.env.LIVEKIT_API_SECRET;
const room = process.env.ROOM_NAME;


if (!apiKey || !apiSecret) throw new Error('Missing LiveKit API credentials in env');


const at = new AccessToken(apiKey, apiSecret, { identity });
const grant = new VideoGrant({ roomJoin: true, room });
at.addGrant(grant);
// token TTL defaults; you can set at.ttl = 3600;
return at.toJwt();
}


module.exports = { createToken };