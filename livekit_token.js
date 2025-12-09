
const { AccessToken, AgentDispatchClient, RoomServiceClient } = require('livekit-server-sdk');
// import { RoomConfiguration } from '@livekit/protocol';
require('dotenv').config();

// function createToken(identity) {
//   const at = new AccessToken(
//     process.env.LIVEKIT_API_KEY,
//     process.env.LIVEKIT_API_SECRET,
//     { identity }
//   );
//   at.addGrant(new VideoGrant({
//     roomJoin: true,
//     room: process.env.ROOM_NAME
//   }));
//   return at.toJwt();
// }


function createToken(identity, roomName, agentId) {
  
  const agentName = "twil-call-agent";

  // Prepare attributes with agentId if provided
  const attributes = agentId ? { agent: agentId } : {};
  
  // Create AccessToken with identity, ttl, and attributes
  const tokenOptions = {
    identity,
    ttl: '60m'
  };
  
  // Only add attributes if agentId is provided
  if (agentId) {
    tokenOptions.attributes = attributes;
  }
  
  console.log("tokenOptions", tokenOptions);
  
  const at = new AccessToken(process.env.LIVEKIT_API_KEY, process.env.LIVEKIT_API_SECRET, tokenOptions);
  
  const grant = {
    room: roomName,
    roomJoin: true,
    canPublish: true,
    canPublishData: true,
    canSubscribe: true,
  };
  at.addGrant(grant);
  
  // if (agentName) {
  //   at.roomConfig = new RoomConfiguration({
  //   agents: [{ agentName }],
  //   });
  // }
  
  return at.toJwt();
}

module.exports = { createToken };
