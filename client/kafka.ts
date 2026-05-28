import { Buffer } from "node:buffer";
import {
  connect,
  sendKafkaRequest,
  buildProduceRequest,
  buildFetchRequest,
  buildApiVersionsRequest,
  buildDescribeTopicPartitionsRequest,
  KafkaBinaryReader,
} from "./kafka-client";

export interface KafkaMessage {
  offset: bigint;
  key: string;
  value: string;
}

export interface ProduceResult {
  topic: string;
  partition: number;
  offset: bigint;
  error: number;
}

export interface TopicInfo {
  name: string;
  errorCode: number;
  partitions: {
    id: number;
    leader: number;
    errorCode: number;
  }[];
}

export class KafkaClient {
  private socket: any = null;
  private correlationId = 0;
  private clientId: string;
  private host: string;
  private port: number;

  constructor(opts: { clientId?: string; host?: string; port?: number } = {}) {
    this.clientId = opts.clientId ?? "bun-kafka-client";
    this.host = opts.host ?? "127.0.0.1";
    this.port = opts.port ?? 9092;
  }

  async connect(): Promise<void> {
    this.socket = await connect(this.host, this.port);
  }

  async close(): Promise<void> {
    this.socket?.destroy();
    this.socket = null;
  }

  async produce(
    topic: string,
    partition: number,
    key: string,
    value: string
  ): Promise<ProduceResult> {
    this.ensureConnected();
    this.correlationId++;

    const req = buildProduceRequest(
      topic,
      partition,
      Buffer.from(key, "utf-8"),
      Buffer.from(value, "utf-8"),
      this.clientId,
      9
    );

    const resp = await sendKafkaRequest(this.socket, req);
    const r = new KafkaBinaryReader(resp);
    r.readInt32(); // correlationID

    const numTopics = r.readUvarint() - 1;
    for (let i = 0; i < numTopics; i++) {
      const t = r.readCompactString();
      const numParts = r.readUvarint() - 1;
      for (let j = 0; j < numParts; j++) {
        const pid = r.readInt32();
        const errCode = r.readInt16();
        const baseOffset = r.readInt64();
        return { topic: t, partition: pid, offset: baseOffset, error: errCode };
      }
    }

    return { topic, partition, offset: -1n, error: -1 };
  }

  async fetch(
    topic: string,
    partition: number,
    offset: bigint = 0n,
    maxBytes: number = 1048576
  ): Promise<KafkaMessage[]> {
    this.ensureConnected();
    this.correlationId++;

    const req = buildFetchRequest(
      topic,
      partition,
      offset,
      maxBytes,
      this.clientId,
      13
    );
    const resp = await sendKafkaRequest(this.socket, req);

    const r = new KafkaBinaryReader(resp);
    r.readInt32(); // correlationID
    r.readInt16(); // errorCode
    r.readInt32(); // sessionID

    const numTopics = r.readUvarint() - 1;
    const messages: KafkaMessage[] = [];

    for (let i = 0; i < numTopics; i++) {
      r.readCompactString(); // topic name
      const numParts = r.readUvarint() - 1;
      for (let j = 0; j < numParts; j++) {
        r.readInt32(); // partitionID
        r.readInt16(); // errorCode
        r.readInt64(); // highWatermark
        r.readInt64(); // lastStableOffset
        r.readInt64(); // logStartOffset
        r.readInt64(); // abortedTransactions

        const batchData = r.readCompactBytes();
        if (batchData && batchData.length > 0) {
          messages.push(...parseRecordBatch(batchData));
        }
        r.readUvarint(); // tagged fields
      }
      r.readUvarint(); // tagged fields
    }

    return messages;
  }

  async listTopics(topics: string[] = []): Promise<TopicInfo[]> {
    this.ensureConnected();
    this.correlationId++;

    const req = buildDescribeTopicPartitionsRequest(
      topics,
      this.clientId,
      0
    );
    const resp = await sendKafkaRequest(this.socket, req);

    const r = new KafkaBinaryReader(resp);
    r.readInt32(); // correlationID
    r.readInt16(); // errorCode

    const numTopics = r.readUvarint() - 1;
    const result: TopicInfo[] = [];

    for (let i = 0; i < numTopics; i++) {
      const name = r.readCompactString();
      const topicErr = r.readInt16();
      const parts: TopicInfo["partitions"] = [];

      const numParts = r.readUvarint() - 1;
      for (let j = 0; j < numParts; j++) {
        const pid = r.readInt32();
        const partErr = r.readInt16();
        const leader = r.readInt32();
        r.readInt64(); // offset
        r.readUvarint(); // replica nodes
        r.readUvarint(); // isr nodes
        r.readUvarint(); // tagged fields
        parts.push({ id: pid, leader, errorCode: partErr });
      }
      r.readBool(); // isAuthorized
      r.readUvarint(); // tagged fields

      result.push({ name, errorCode: topicErr, partitions: parts });
    }

    return result;
  }

  async getApiVersions(): Promise<{ apiKey: number; min: number; max: number }[]> {
    this.ensureConnected();
    this.correlationId++;

    const req = buildApiVersionsRequest(this.clientId, 3);
    const resp = await sendKafkaRequest(this.socket, req);

    const r = new KafkaBinaryReader(resp);
    r.readInt32(); // correlationID
    r.readInt16(); // errorCode

    const numAPIs = r.readUvarint() - 1;
    const apis: { apiKey: number; min: number; max: number }[] = [];

    for (let i = 0; i < numAPIs; i++) {
      const apiKey = r.readInt16();
      const minVer = r.readInt16();
      const maxVer = r.readInt16();
      r.readUvarint(); // tagged fields
      apis.push({ apiKey, min: minVer, max: maxVer });
    }

    return apis;
  }

  private ensureConnected() {
    if (!this.socket) throw new Error("Not connected. Call connect() first.");
  }
}

function readZigzag(reader: KafkaBinaryReader): number {
  const raw = reader.readUvarint();
  return (raw >>> 1) ^ -(raw & 1);
}

function parseRecordBatch(data: Buffer): KafkaMessage[] {
  const br = new KafkaBinaryReader(data);
  const baseOffset = br.readInt64();
  br.readInt32(); br.readInt8(); br.readInt32(); br.readInt16();
  br.readInt32(); // lastOffsetDelta
  const baseTimestamp = br.readInt64();
  br.readInt64(); br.readInt64(); br.readInt16(); br.readInt32();
  const numRecords = br.readInt32();

  const messages: KafkaMessage[] = [];
  for (let i = 0; i < numRecords; i++) {
    const innerLenRaw = br.readUvarint();
    const innerLen = (innerLenRaw >>> 1) ^ -(innerLenRaw & 1);
    if (innerLen <= 0 || br.remaining() < innerLen) break;

    br.readInt8(); // attrs
    readZigzag(br); // tsDelta
    const offsetDelta = readZigzag(br);

    const keyLen = readZigzag(br);
    let key = "";
    if (keyLen >= 0) key = br.readRaw(keyLen).toString("utf-8");

    const valLen = readZigzag(br);
    let value = "";
    if (valLen >= 0) value = br.readRaw(valLen).toString("utf-8");

    const numHeaders = readZigzag(br);
    for (let h = 0; h < numHeaders; h++) {
      const hkLen = readZigzag(br);
      if (hkLen >= 0) br.readRaw(hkLen);
      const hvLen = readZigzag(br);
      if (hvLen >= 0) br.readRaw(hvLen);
    }

    messages.push({ offset: baseOffset + BigInt(offsetDelta), key, value });
  }
  return messages;
}
