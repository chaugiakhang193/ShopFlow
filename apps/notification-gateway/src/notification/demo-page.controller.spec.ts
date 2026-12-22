import type { Response } from 'express';
import { EventEmitter } from 'node:events';
import { runInNewContext } from 'node:vm';
import { DemoPageController } from './demo-page.controller.js';

class DemoSocket extends EventEmitter {
  close(): void {
    this.emit('disconnect');
  }
}

function openDemo() {
  let html = '';
  const response = {
    type: () => response,
    send: (body: string) => {
      html = body;
    },
  };
  new DemoPageController().show(response as unknown as Response);
  const script = html.split('<script>')[1]?.split('</script>')[0];
  expect(script).toBeDefined();
  const state = { textContent: 'disconnected' };
  const token = { value: '' };
  const rows: { textContent: string }[] = [];
  let click!: () => void;
  const elements = {
    state,
    token,
    events: {
      prepend: (item: { textContent: string }) => rows.unshift(item),
      replaceChildren: () => {
        rows.length = 0;
      },
    },
    connect: {
      addEventListener: (_event: string, listener: () => void) => {
        click = listener;
      },
    },
  };
  const sockets: DemoSocket[] = [];
  runInNewContext(script!, {
    document: {
      getElementById: (id: keyof typeof elements) => elements[id],
      createElement: () => ({ textContent: '' }),
    },
    io: () => {
      const socket = new DemoSocket();
      sockets.push(socket);
      return socket;
    },
  });
  return {
    state,
    token,
    rows,
    sockets,
    connect: (value: string) => {
      token.value = value;
      click();
    },
  };
}

const payload = {
  occurredAt: '2026-01-01T00:00:00Z',
  orderId: 'order-1',
  status: 'RESERVED',
};

it('clears previous orders and ignores callbacks from the old socket', () => {
  const demo = openDemo();
  demo.connect('alice-token');
  const alice = demo.sockets[0];
  alice.emit('connect');
  alice.emit('order.status', payload);
  expect(demo.rows).toHaveLength(1);

  demo.connect('bob-token');
  expect(demo.rows).toHaveLength(0);
  expect(demo.state.textContent).toBe('connecting');

  alice.emit('connect');
  alice.emit('connect_error', new Error('old token'));
  alice.emit('disconnect');
  alice.emit('order.status', payload);
  expect(demo.state.textContent).toBe('connecting');
  expect(demo.rows).toHaveLength(0);

  const bob = demo.sockets[1];
  bob.emit('connect');
  bob.emit('order.status', payload);
  expect(demo.state.textContent).toBe('connected');
  expect(demo.rows).toHaveLength(1);
});

it('shows disconnection when the current transport closes', () => {
  const demo = openDemo();
  demo.connect('alice-token');
  const socket = demo.sockets[0];
  socket.emit('connect');
  socket.emit('disconnect');
  expect(demo.state.textContent).toBe('disconnected');
});
