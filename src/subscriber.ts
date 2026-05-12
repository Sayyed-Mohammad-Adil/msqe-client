import WebSocket from "ws";
import { EventEmitter } from "events";
import { MessageEnvelope, ReplayRequest, SubscriberOptions } from "./types.js";

/**
 * The MSQE Subscriber client.
 * Connects to the MSQE broker, registers to topics, and processes messages in a consumer loop.
 * Features built-in cluster failover and auto-reconnection.
 */
export class Subscriber extends EventEmitter {
  private opts: SubscriberOptions;
  private ws: WebSocket | null = null;
  private reconnectTimer: any = null;
  private reconnectAttempts = 0;
  private urls: string[];
  private currentUrlIndex = 0;

  constructor(opts: SubscriberOptions) {
    super();
    this.opts = { ...opts, autoReconnect: opts.autoReconnect ?? true };
    
    this.urls = opts.urls ?? [];
    if (opts.url && !this.urls.includes(opts.url)) {
      this.urls.unshift(opts.url);
    }
    if (this.urls.length === 0) {
      throw new Error("Subscriber requires at least one url in 'url' or 'urls'");
    }

    this.connect();
  }

  private connect(): void {
    const targetUrl = this.urls[this.currentUrlIndex];
    this.ws = new WebSocket(targetUrl);

    this.ws.on("open", () => {
      this.reconnectAttempts = 0;
      this.resubscribe();
      this.emit("connect");
      this.emit("ready");
    });

    this.ws.on("message", (raw) => this.handleMessage(raw.toString()));
    this.ws.on("close", () => {
      this.emit("disconnect");
      this.scheduleReconnect();
    });
    this.ws.on("error", (err) => {
      this.emit("error", err);
      this.scheduleReconnect();
    });
  }

  private resubscribe(): void {
    if (this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({
        type: "subscribe",
        topics: this.opts.topics ?? this.opts.events ?? [],
        events: this.opts.events ?? this.opts.topics ?? [],
        groupId: this.opts.groupId ?? null,
        routingPattern: this.opts.routingPattern ?? null,
        qos: this.opts.qos ?? 1,
      }));
    }
  }

  private scheduleReconnect(): void {
    if (!this.opts.autoReconnect || this.reconnectTimer) return;
    const baseDelay = this.opts.reconnectDelay ?? 3000;
    const delay = Math.min(baseDelay * 2 ** this.reconnectAttempts, 30_000);
    this.reconnectAttempts++;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, delay);
  }

  private handleMessage(raw: string): void {
    try {
      const msg = JSON.parse(raw);
      
      if (msg.type === "error" && msg.code === "NOT_LEADER") {
        this.rotateUrlAndReconnect();
        return;
      }

      const envelope = msg as MessageEnvelope;
      const payload = envelope.payload ?? envelope.data;
      
      this.emit("message", envelope);
      this.emit("data", payload, envelope);
      this.emit(envelope.topic, payload, envelope);
      
      if (envelope.qos > 0) this.ack(envelope.id);
    } catch (err) {
      this.emit("error", err);
    }
  }

  private rotateUrlAndReconnect(): void {
    if (this.urls.length > 1) {
      this.currentUrlIndex = (this.currentUrlIndex + 1) % this.urls.length;
    }
    if (this.ws) {
      this.ws.terminate();
    }
  }

  /**
   * Starts the active consumer loop to process incoming messages.
   * 
   * @param config - Configuration object containing the `eachMessage` async handler.
   */
  public async run(config: { eachMessage: (payload: any, envelope: MessageEnvelope) => Promise<void> | void }): Promise<void> {
    this.on("data", async (payload, envelope) => {
      try {
        await config.eachMessage(payload, envelope);
      } catch (err) {
        console.error(`[Subscriber] Error in eachMessage handler:`, err);
        this.emit("handler_error", err, envelope);
      }
    });
  }

  private ack(id: string): void {
    if (this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({ type: "ack", messageId: id }));
    }
  }

  /**
   * Requests a replay of historical messages from the broker.
   * Replayed messages are delivered via the normal `eachMessage` consumer loop.
   * 
   * @param req - Configuration object specifying offsets, timestamps, and filters for the replay.
   */
  public requestReplay(req: ReplayRequest = {}): void {
    if (this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({ type: "replay", payload: req }));
    }
  }

  /**
   * Closes the active WebSocket connection and halts any automatic reconnection attempts.
   */
  public disconnect(): void {
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    this.reconnectTimer = null;
    this.opts.autoReconnect = false;
    this.ws?.close();
  }
}
