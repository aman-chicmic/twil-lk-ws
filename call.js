const TWILIO_SID = process.env.TWILIO_SID;
const TWILIO_AUTH_TOKEN = process.env.TWILIO_AUTH_TOKEN;
const client = require("twilio")(TWILIO_SID, TWILIO_AUTH_TOKEN);

client.calls.create({
  to: "+918894407409",        // destination number
  from: "+12164467542", // your twilio caller ID
  url: "https://f601a42d87ef.ngrok-free.app/twiml"  // SAME TWIML as inbound
});
