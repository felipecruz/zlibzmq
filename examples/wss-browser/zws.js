// SPDX-License-Identifier: MPL-2.0
// A minimal ZWS 2.0 (ZeroMQ over WebSocket, https://rfc.zeromq.org/spec/45/)
// client for browsers and Node (>= 22, which has a global WebSocket).
// No dependencies; load it with <script src="zws.js"> or require().
//
//   const sub = new Zws.Sub("wss://localhost:8443/updates");
//   sub.onmessage = (frames) => console.log(Zws.text(frames[0]), Zws.text(frames[1]));
//   sub.subscribe("time");
//
// It speaks the bare "ZWS2.0" subprotocol: browsers can't offer the
// "ZWS2.0/NULL" style names (WebSocket subprotocols are HTTP tokens, which
// can't contain "/"), and bare ZWS2.0 has no security handshake: each side
// sends its routing id as its first message, then messages flow. So there
// is no Socket-Type check either; connect to a compatible socket. Each
// WebSocket binary message is one frame: a flags byte (MORE = 1,
// COMMAND = 2) and the body. Subscriptions go out as ZMTP 3.0 style data
// frames, 0x01/0x00 + topic. The browser handles WebSocket pings, masking
// and TLS (wss://) itself; for authentication, rely on the TLS server
// certificate and your own application protocol.

(function (root) {
  "use strict";

  const MORE = 1;
  const COMMAND = 2;
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();

  /** Bytes of a string (UTF-8) or a Uint8Array/ArrayBuffer as is. */
  function bytes(part) {
    if (typeof part === "string") return encoder.encode(part);
    if (part instanceof ArrayBuffer) return new Uint8Array(part);
    return part;
  }

  /** A frame's bytes as a UTF-8 string. */
  function text(frame) {
    return decoder.decode(frame);
  }

  function concat(parts) {
    const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
    let i = 0;
    for (const p of parts) {
      out.set(p, i);
      i += p.length;
    }
    return out;
  }

  /** Socket types this client can play (the peer must be compatible). */
  const TYPES = ["PAIR", "SUB", "REQ", "DEALER", "PUSH", "PULL"];

  /**
   * One connection to a ZeroMQ socket over ws:// or wss://. `type` is the
   * role this side plays ("SUB", "DEALER", ...); `options.routingId` is
   * what a ROUTER peer will see. Set the callbacks before it opens:
   *   onready()              routing ids exchanged; messages can flow
   *   onmessage(frames)      a whole message: an array of Uint8Array
   *   onclose(reason)        the connection ended (no reconnects here)
   */
  class Socket {
    constructor(url, type, options = {}) {
      if (!TYPES.includes(type)) throw new Error("unsupported socket type " + type);
      this.type = type;
      this.ready = false;
      this.queue = [];
      this.parts = [];
      this.onready = null;
      this.onmessage = null;
      this.onclose = null;
      const WS = options.WebSocket || root.WebSocket;
      this.ws = new WS(url, ["ZWS2.0"]);
      this.ws.binaryType = "arraybuffer";
      this.ws.onopen = () => {
        if (this.ws.protocol !== "ZWS2.0") return this.fail("server chose " + (this.ws.protocol || "no subprotocol"));
        // Our routing id comes first.
        this.ws.send(concat([Uint8Array.of(0), bytes(options.routingId || "")]));
      };
      this.ws.onmessage = (event) => this.receive(new Uint8Array(event.data));
      this.ws.onclose = (event) => this.closed(event.reason || "closed (code " + event.code + ")");
      this.ws.onerror = () => {}; // followed by onclose
    }

    /** Sends a message: one or more frames (strings or bytes). */
    send(frames) {
      if (!Array.isArray(frames)) frames = [frames];
      const encoded = frames.map((f, i) => concat([Uint8Array.of(i < frames.length - 1 ? MORE : 0), bytes(f)]));
      if (this.ready) encoded.forEach((f) => this.ws.send(f));
      else this.queue.push(...encoded);
    }

    close() {
      this.ws.close();
    }

    receive(data) {
      if (data.length === 0) return this.fail("empty frame");
      const flags = data[0];
      const body = data.subarray(1);
      if (flags & COMMAND) return; // no commands without a mechanism
      if (!this.ready) {
        // The peer's routing id: the handshake is done.
        this.ready = true;
        this.queue.forEach((f) => this.ws.send(f));
        this.queue = [];
        if (this.onready) this.onready();
        return;
      }
      this.parts.push(body);
      if (flags & MORE) return;
      const frames = this.parts;
      this.parts = [];
      if (this.onmessage) this.onmessage(frames);
    }

    fail(reason) {
      this.ws.close(1002, reason.slice(0, 120));
      this.closed(reason);
    }

    closed(reason) {
      if (this.isClosed) return;
      this.isClosed = true;
      this.ready = false;
      if (this.onclose) this.onclose(reason);
    }
  }

  /** A SUB socket: subscribe to topic prefixes ("" for everything). */
  class Sub extends Socket {
    constructor(url, options) {
      super(url, "SUB", options);
    }

    subscribe(topic) {
      this.send(concat([Uint8Array.of(1), bytes(topic)]));
    }

    unsubscribe(topic) {
      this.send(concat([Uint8Array.of(0), bytes(topic)]));
    }
  }

  const Zws = { Socket, Sub, text };
  root.Zws = Zws;
  if (typeof module !== "undefined" && module.exports) module.exports = Zws;
})(typeof globalThis !== "undefined" ? globalThis : this);
