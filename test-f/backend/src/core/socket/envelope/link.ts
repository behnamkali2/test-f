import type { Socket } from 'socket.io';
import type { Envelope } from './envelope.js';
import { envelopeToWire } from './envelope.js';
import { log, errMsg } from '../../../shared/logger/index.js';

export interface Link {
  emit(event: 'order' | 'event', env: Envelope, onAck?: () => void): void;
  send(frame: Buffer): boolean;
  isConnected(): boolean;
}

export class SocketLink implements Link {
  constructor(private socket: Socket) {}

  emit(event: 'order' | 'event', env: Envelope, onAck?: () => void): void {
    if (!this.isConnected()) return;
    try {
      this.socket.emit(event, envelopeToWire(env), onAck ? () => onAck() : undefined);
    } catch (err) {
      log.warn(`Emit failed: ${errMsg(err)}`);
    }
  }

  send(frame: Buffer): boolean {
    if (!this.isConnected()) return false;
    try {
      this.socket.emit('binary', frame);
      return true;
    } catch (err) {
      log.warn(`Binary send failed: ${errMsg(err)}`);
      return false;
    }
  }

  isConnected(): boolean {
    return this.socket.connected;
  }
}


/** Link that delivers orders to a device over Firebase RTDB (real-time SSE on device). */
export class FirebaseDeviceLink implements Link {
  private online = true;

  constructor(private readonly deviceId: string, private readonly pushOrder: (deviceId: string, json: string) => Promise<void>) {}

  setOnline(v: boolean): void {
    this.online = v;
  }

  emit(event: 'order' | 'event', env: Envelope, onAck?: () => void): void {
    if (event !== 'order') return;
    const wire = envelopeToWire(env);
    const json = typeof wire === 'string' ? wire : JSON.stringify(wire);
    void this.pushOrder(this.deviceId, json)
      .then(() => {
        if (onAck) onAck();
      })
      .catch((err) => log.warn(`Firebase order push failed: ${errMsg(err)}`));
  }

  send(_frame: Buffer): boolean {
    // server->device binary not used on RTDB path currently
    return false;
  }

  isConnected(): boolean {
    return this.online;
  }
}
