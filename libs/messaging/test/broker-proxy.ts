import { connect, createServer, type AddressInfo, type Socket } from 'node:net';

export interface BrokerProxy {
  port: number;
  /** Refuses new connections and cuts the open ones. */
  cut(): Promise<void>;
  /** Keeps the open connections and holds back what the broker sends. */
  stall(): void;
  /** Accepts connections again on the same port. */
  restore(): Promise<void>;
}

/**
 * startBrokerProxy listens on a free loopback port and forwards every
 * connection to the broker. A suite cuts its own connections through it,
 * while the broker and the other clients keep running.
 */
export async function startBrokerProxy(
  brokerPort: number,
): Promise<BrokerProxy> {
  const clients = new Set<Socket>();
  const brokers = new Set<Socket>();
  const server = createServer((client) => {
    const broker = connect(brokerPort, '127.0.0.1');
    clients.add(client);
    brokers.add(broker);
    client.on('close', () => {
      clients.delete(client);
      broker.destroy();
    });
    broker.on('close', () => {
      brokers.delete(broker);
      client.destroy();
    });
    // Each 'error' is followed by the 'close' handled above.
    client.on('error', () => undefined);
    broker.on('error', () => undefined);
    client.pipe(broker).pipe(client);
  });

  const listen = (port: number) =>
    new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(port, '127.0.0.1', () => {
        server.off('error', reject);
        resolve();
      });
    });

  await listen(0);
  const { port } = server.address() as AddressInfo;
  return {
    port,
    cut: async () => {
      if (!server.listening) {
        return;
      }
      const closed = new Promise((resolve) => server.close(resolve));
      clients.forEach((client) => client.destroy());
      await closed;
    },
    stall: () => brokers.forEach((broker) => broker.pause()),
    restore: () => listen(port),
  };
}
