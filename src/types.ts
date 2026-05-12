export type QoS = 0 | 1 | 2;

export interface MessageEnvelope<T = unknown> {
  id: string;
  topic: string;
  partition: number;
  offset: number;
  routingKey: string;
  qos: QoS;
  timestamp: number;
  producerId: string;
  retryCount: number;
  ack: boolean;
  dlq: boolean;
  payload: T;
  headers?: Record<string, string>;
  event?: string;
  data?: T;
}

export interface TopicRegistry {
  [topic: string]: unknown;
}

export interface PublishOptions {
  qos?: QoS;
  routingKey?: string;
  headers?: Record<string, string>;
  partition?: number;
}

export interface PublisherOptions {
  port?: number;
  partitions?: number;
  retryLimit?: number;
  ackTimeout?: number;
  producerId?: string;
}

export interface SubscriberOptions {
  url?: string;
  urls?: string[];
  topics?: string[];
  events?: string[];
  groupId?: string;
  routingPattern?: string;
  qos?: QoS;
  autoReconnect?: boolean;
  reconnectDelay?: number;
}

export interface ReplayRequest {
  fromOffset?: number;
  fromTimestamp?: number;
  topic?: string;
  event?: string;
  routingPattern?: string;
  ack?: boolean;
  limit?: number;
}

export interface SettingsOptions {
  topicRetention?: Record<string, number>;
  retryLimit?: number;
  ackTimeout?: number;
  logDir?: string;
  authUsers?: Record<string, string>;
  jwtSecret?: string;
  partitions?: number;
  dlqTopic?: string;
  maxQueueSize?: number;
  messageTimeout?: number;
  topicMessageTimeout?: Record<string, number>;
}
