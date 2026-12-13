// SPDX-License-Identifier: MPL-2.0
// Checks zws.js against a running server.c from Node (>= 22, whose global
// WebSocket is the browser API): subscribes to "counter", expects two
// consecutive values, then unsubscribes.
//
//   NODE_EXTRA_CA_CERTS=cert.pem node smoke-test.js [url]

"use strict";
const Zws = require("./zws.js");

const url = process.argv[2] || "wss://localhost:8443/updates";
const timer = setTimeout(() => {
  console.error("timed out");
  process.exit(1);
}, 10000);

const sub = new Zws.Sub(url);
const seen = [];
sub.onready = () => {
  console.log("connected");
  sub.subscribe("counter");
};
sub.onmessage = ([topic, payload]) => {
  const t = Zws.text(topic);
  if (t !== "counter") {
    console.error(`unexpected topic ${t}`);
    process.exit(1);
  }
  seen.push(Number(Zws.text(payload)));
  console.log(`${t} ${seen[seen.length - 1]}`);
  if (seen.length === 2) {
    if (seen[1] !== seen[0] + 1) {
      console.error("counter did not go up by one");
      process.exit(1);
    }
    sub.unsubscribe("counter");
    clearTimeout(timer);
    sub.onclose = null;
    sub.close();
    console.log("ok");
  }
};
sub.onclose = (reason) => {
  console.error(`closed: ${reason}`);
  process.exit(1);
};
