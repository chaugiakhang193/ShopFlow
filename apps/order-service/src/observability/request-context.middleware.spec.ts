import { EventEmitter } from 'node:events';
import { getContext } from '@shopflow/boundary';
import { createPinoLogger } from '@shopflow/common';
import type { Request, Response } from 'express';
import { RequestContextMiddleware } from './request-context.middleware.js';

interface FakeResponse extends EventEmitter {
  statusCode: number;
  writableFinished: boolean;
  headers: Record<string, string>;
  setHeader(name: string, value: string): void;
}

function fakeResponse(): FakeResponse {
  const res = new EventEmitter() as FakeResponse;
  res.statusCode = 200;
  res.writableFinished = false;
  res.headers = {};
  res.setHeader = (name, value) => {
    res.headers[name] = value;
  };
  return res;
}

function fakeRequest(url: string, requestId?: string): Request {
  return {
    method: 'GET',
    originalUrl: url,
    header: (name: string) => (name === 'x-request-id' ? requestId : undefined),
  } as unknown as Request;
}

function setup() {
  const lines: Record<string, unknown>[] = [];
  const sink = {
    write: (line: string) => {
      lines.push(JSON.parse(line) as Record<string, unknown>);
    },
  };
  const middleware = new RequestContextMiddleware(
    createPinoLogger('order-service', 'info', sink),
  );
  return { middleware, lines };
}

describe('RequestContextMiddleware', () => {
  it('runs next inside a context holding the request id', () => {
    const { middleware } = setup();
    const res = fakeResponse();
    let seen: string | undefined;

    middleware.use(
      fakeRequest('/health', 'req-7'),
      res as unknown as Response,
      () => {
        seen = getContext()?.reqId;
      },
    );

    expect(seen).toBe('req-7');
    expect(res.headers['x-request-id']).toBe('req-7');
  });

  it('logs the start and the completed response without the query string', () => {
    const { middleware, lines } = setup();
    const res = fakeResponse();

    middleware.use(
      fakeRequest('/orders?email=a@example.com', 'req-8'),
      res as unknown as Response,
      () => {},
    );
    res.statusCode = 503;
    res.writableFinished = true;
    res.emit('close');

    expect(lines.map((line) => line.msg)).toEqual([
      'request started',
      'request completed',
    ]);
    expect(lines[1]).toMatchObject({
      reqId: 'req-8',
      method: 'GET',
      path: '/orders',
      status: 503,
      ms: expect.any(Number),
    });
    expect(JSON.stringify(lines)).not.toContain('example.com');
  });

  it('logs an aborted request at warn when the client hangs up first', () => {
    const { middleware, lines } = setup();
    const res = fakeResponse();

    middleware.use(
      fakeRequest('/health'),
      res as unknown as Response,
      () => {},
    );
    res.emit('close');

    expect(lines[1]).toMatchObject({
      level: 40,
      msg: 'request aborted',
      aborted: true,
    });
  });
});
