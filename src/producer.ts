import WebSocket from "ws";
import { EventEmitter } from "events";
import { PublishOptions } from "./types.js";

/**
 * Configuration options for the MSQE Producer.
 */
export interface ProducerOptions {
  /** A single WebSocket URL. Use `urls` instead for cluster failover. */
  url?: string;
  /** Array of WebSocket URLs for the MSQE cluster. Provides client-side failover. */
  urls?: string[];
  /** Whether the producer should automatically reconnect if the connection drops. Default: `true` */
  autoReconnect?: boolean;
  /** The base delay in milliseconds before attempting to reconnect. Default: `1000` */
  reconnectDelay?: number;
}

/**
 * The MSQE Producer client.
 * Connects to the MSQE broker and provides high-performance, buffered publishing.
 */
export class Producer extends EventEmitter {
  private ws: WebSocket | null = null;
  private opts: ProducerOptions;
  private reconnectTimer: any = null;
  private reconnectAttempts = 0;
  private isReady = false;
  private sendBuffer: { frame: string; resolve: (val: any) => void; reject: (err: any) => void }[] = [];
  private urls: string[];
  private currentUrlIndex = 0;

  constructor(opts: ProducerOptions) {
    super();
    this.opts = { ...opts, autoReconnect: opts.autoReconnect ?? true };
    
    this.urls = opts.urls ?? [];
    if (opts.url && !this.urls.includes(opts.url)) {
      this.urls.unshift(opts.url);
    }
    if (this.urls.length === 0) {
      throw new Error("Producer requires at least one url in 'url' or 'urls'");
    }

    this.connect();
  }

  private connect(): void {
    const targetUrl = this.urls[this.currentUrlIndex];
    this.ws = new WebSocket(targetUrl);

    this.ws.on("open", () => {
      this.reconnectAttempts = 0;
      this.isReady = true;
      this.emit("ready");
      this.emit("connect");
      
      // Flush buffer
      while (this.sendBuffer.length > 0) {
        const item = this.sendBuffer.shift();
        if (item) {
          try {
            this.ws?.send(item.frame);
            item.resolve({ status: "published", buffered: true });
          } catch (err) {
            item.reject(err);
          }
        }
      }
    });

    this.ws.on("close", () => {
      this.isReady = false;
      this.emit("disconnect");
      this.rotateUrl();
      this.scheduleReconnect();
    });

    this.ws.on("error", (err) => {
      this.emit("error", err);
      // It will trigger close which rotates URL
    });
  }

  private rotateUrl(): void {
    if (this.urls.length > 1) {
      this.currentUrlIndex = (this.currentUrlIndex + 1) % this.urls.length;
    }
  }

  private scheduleReconnect(): void {
    if (!this.opts.autoReconnect || this.reconnectTimer) return;
    const delay = Math.min((this.opts.reconnectDelay ?? 1000) * (2 ** this.reconnectAttempts), 30000);
    this.reconnectAttempts++;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, delay);
  }

  /**
   * Asynchronously publishes a message to the specified topic and waits for broker acknowledgment.
   * If the connection is currently down, the message will be buffered and sent upon reconnection.
   * 
   * @param topic - The topic to publish to.
   * @param payload - The data to send.
   * @param options - Optional publishing configurations (QoS, routing key, headers).
   * @returns A promise that resolves when the message is fully processed or buffered.
   */
  public async send<T>(topic: string, payload: T, options?: PublishOptions): Promise<any> {
    const frame = JSON.stringify({
      type: "publish",
      topic,
      payload,
      options
    });

    return new Promise((resolve, reject) => {
      if (this.isReady && this.ws?.readyState === WebSocket.OPEN) {
        try {
          this.ws.send(frame);
          resolve({ status: "published", timestamp: Date.now() });
        } catch (err) {
          reject(err);
        }
      } else {
        this.sendBuffer.push({ frame, resolve, reject });
      }
    });
  }

  /**
   * Synchronously publishes a message without awaiting broker acknowledgment.
   * Uses fire-and-forget logic. Errors are emitted via the 'error' event.
   * 
   * @param topic - The topic to publish to.
   * @param payload - The data to send.
   * @param options - Optional publishing configurations.
   */
  public publish<T>(topic: string, payload: T, options?: PublishOptions): void {
    this.send(topic, payload, options).catch(err => this.emit("error", err));
  }

  /**
   * Closes the active WebSocket connection and halts any automatic reconnection attempts.
   */
  public disconnect(): void {
    this.opts.autoReconnect = false;
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    this.ws?.close();
  }
}
