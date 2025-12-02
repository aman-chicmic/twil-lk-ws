import { AccessToken } from "@livekit/node-client";

export function createToken(identity = "twilio_bridge") {
  const at = new AccessToken(
    process.env.LK_API_KEY,
    process.env.LK_API_SECRET,
    {
      identity,
      ttl: 3600,
    }
  );

  at.addGrant({
    roomJoin: true,
    room: process.env.LK_ROOM,   // e.g. "assistant-room"
    canPublish: true,
    canSubscribe: true,
  });

  return at.toJwt();
}
