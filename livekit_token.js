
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


function createToken(identity) {
  
  const agentName = "twil-call-agent";

  const at = new AccessToken(process.env.LIVEKIT_API_KEY, process.env.LIVEKIT_API_SECRET, { identity });
  
  const grant = {
    room: process.env.ROOM_NAME,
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
