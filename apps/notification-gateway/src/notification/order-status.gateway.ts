import { Inject, Injectable } from '@nestjs/common';
import {
  OnGatewayConnection,
  OnGatewayDisconnect,
  OnGatewayInit,
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import type { JwtOptions } from '@shopflow/auth';
import { verifyUserToken } from '@shopflow/auth';
import type { Logger } from 'pino';
import type { Server, Socket } from 'socket.io';
import { JWT_OPTIONS } from './auth-tokens.js';
import { PINO_LOGGER } from '../observability/tokens.js';

// The user room lets order updates reach every tab owned by the same user.
export const roomOf = (userId: string): string => `user:${userId}`;

/**
 * OrderStatusGateway owns the Socket.IO endpoint. Every socket presents a
 * user token in the handshake, and the server middleware rejects the
 * handshake before a connection event ever fires.
 */
@Injectable()
@WebSocketGateway()
export class OrderStatusGateway
  implements OnGatewayInit<Server>, OnGatewayConnection, OnGatewayDisconnect
{
  @WebSocketServer()
  server: Server | undefined;

  constructor(
    @Inject(JWT_OPTIONS) private readonly jwtOptions: JwtOptions,
    @Inject(PINO_LOGGER) private readonly logger: Logger,
  ) {}

  /**
   * afterInit registers the handshake middleware. Socket.IO runs it during
   * the upgrade, before the connection is established, so an unverified
   * socket never reaches handleConnection. The failure reason stays
   * constant: the client cannot act on it and a wrong token can probe it.
   */
  afterInit(server: Server): void {
    server.use((socket: Socket, next: (error?: Error) => void) => {
      const token = socket.handshake.auth?.token;
      if (typeof token !== 'string' || token === '') {
        next(new Error('unauthorized'));
        return;
      }
      verifyUserToken(token, this.jwtOptions.secret)
        .then((user) => {
          socket.data.userId = user.sub;
          next();
        })
        .catch(() => {
          next(new Error('unauthorized'));
        });
    });
  }

  handleConnection(client: Socket): void {
    const userId = client.data.userId as string;
    // Socket.IO 4.8 declares join as Promise<void> | void because a custom
    // adapter may join asynchronously. The default in-memory adapter adds
    // the socket to the room synchronously. void marks the unawaited call
    // as intended.
    void client.join(roomOf(userId));
    this.logger.info(
      { socketId: client.id, userId },
      'socket connected to the gateway',
    );
  }

  handleDisconnect(client: Socket): void {
    const userId = client.data.userId as string | undefined;
    this.logger.info(
      { socketId: client.id, userId: userId ?? null },
      'socket disconnected from the gateway',
    );
  }

  /**
   * emitOrderStatus pushes one committed order status into the owner's
   * room. The payload carries the order and the moment the worker
   * recorded the status, never the user id: the room already names the
   * recipient.
   */
  emitOrderStatus(
    data: { orderId: string; userId: string; status: string },
    occurredAt: string,
  ): void {
    if (this.server === undefined) {
      throw new Error('OrderStatusGateway.emitOrderStatus ran before init');
    }
    this.server.to(roomOf(data.userId)).emit('order.status', {
      orderId: data.orderId,
      status: data.status,
      occurredAt,
    });
  }
}
