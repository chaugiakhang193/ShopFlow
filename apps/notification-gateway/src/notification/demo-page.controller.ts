import { Controller, Get, Res } from '@nestjs/common';
import type { Response } from 'express';

// One page, no build step and no outside bundle: the Socket.IO server
// serves its own client at /socket.io/socket.io.js, so the page works on
// any host the gateway is reachable from.
const DEMO_PAGE = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ShopFlow order status</title>
<style>
  body { font-family: system-ui, sans-serif; margin: 2rem auto; max-width: 40rem; }
  input, button { font: inherit; }
  #events { line-height: 1.6; padding-left: 1rem; }
</style>
</head>
<body>
<h1>Order status</h1>
<p>
  Issue a token with <code>npm run token -- &lt;userId&gt;</code>, paste it
  below and connect. Place orders with curl; the page only listens.
</p>
<p>
  <input id="token" type="password" autocomplete="off" placeholder="user token">
  <button id="connect" type="button">Connect</button>
  <span id="state">disconnected</span>
</p>
<ul id="events"></ul>
<script src="/socket.io/socket.io.js"></script>
<script>
  let socket = null;
  const stateEl = document.getElementById('state');
  const eventsEl = document.getElementById('events');

  document.getElementById('connect').addEventListener('click', () => {
    const previous = socket;
    socket = null;
    previous?.close();
    eventsEl.replaceChildren();
    // reconnection is off on purpose: a rejected or expired token must
    // fail once and visibly, not loop against the server.
    const current = io({ auth: { token: document.getElementById('token').value }, reconnection: false });
    socket = current;
    stateEl.textContent = 'connecting';
    current.on('connect', () => {
      if (socket !== current) return;
      stateEl.textContent = 'connected';
    });
    current.on('connect_error', (error) => {
      if (socket !== current) return;
      stateEl.textContent = 'rejected: ' + error.message;
    });
    current.on('disconnect', () => {
      if (socket !== current) return;
      socket = null;
      stateEl.textContent = 'disconnected';
    });
    current.on('order.status', (payload) => {
      if (socket !== current) return;
      const item = document.createElement('li');
      // textContent keeps every server field as text, so an order id or
      // status can never become markup on this page.
      item.textContent =
        payload.occurredAt + '  order ' + payload.orderId + '  ' + payload.status;
      eventsEl.prepend(item);
    });
  });
</script>
</body>
</html>`;

@Controller()
export class DemoPageController {
  @Get()
  show(@Res() res: Response): void {
    res.type('html').send(DEMO_PAGE);
  }
}
