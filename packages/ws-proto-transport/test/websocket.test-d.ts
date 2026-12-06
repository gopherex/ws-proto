import { SUBPROTOCOL, WsTransport } from "../dist/index.js";
import type { WebSocketLike, WsTransportOptions } from "../dist/index.js";

const socket: WebSocketLike = new WebSocket("ws://example.test", SUBPROTOCOL);
const options: WsTransportOptions = {
  createSocket: (url) => new WebSocket(url, SUBPROTOCOL),
};

WsTransport.fromSocket(socket);
WsTransport.fromSocket(new WebSocket("ws://example.test", SUBPROTOCOL));
new WsTransport("ws://example.test", options);
