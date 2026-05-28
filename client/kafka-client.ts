import { Buffer } from 'node:buffer'

export class KafkaBinaryWriter {
  private buf: Buffer[] = [];
  private totalLen = 0;

  writeInt8(v: number) {
    const b = Buffer.alloc(1);
    b.writeInt8(v, 0);
    this.buf.push(b);
    this.totalLen += 1;
  }

  writeInt16(v: number) {
    const b = Buffer.alloc(2);
    b.writeInt16BE(v, 0);
    this.buf.push(b);
    this.totalLen += 2;
  }

  writeInt32(v: number) {
    const b = Buffer.alloc(4);
    b.writeInt32BE(v, 0);
    this.buf.push(b);
    this.totalLen += 4;
  }

  writeInt64(v: bigint) {
    const b = Buffer.alloc(8);
    b.writeBigInt64BE(v, 0);
    this.buf.push(b);
    this.totalLen += 8;
  }

  writeString(s: string) {
    this.writeInt16(s.length);
    const b = Buffer.from(s, "utf-8");
    this.buf.push(b);
    this.totalLen += b.length;
  }

  writeCompactString(s: string) {
    this.writeUvarint(s.length + 1);
    const b = Buffer.from(s, "utf-8");
    this.buf.push(b);
    this.totalLen += b.length;
  }

  writeBytes(data: Buffer) {
    this.writeInt32(data.length);
    this.buf.push(data);
    this.totalLen += data.length;
  }

  appendRaw(data: Buffer) {
    this.buf.push(data);
    this.totalLen += data.length;
  }

  writeCompactBytes(data: Buffer) {
    this.writeUvarint(data.length + 1);
    this.buf.push(data);
    this.totalLen += data.length;
  }

  writeBool(v: boolean) {
    this.writeInt8(v ? 1 : 0);
  }

  writeUvarint(v: number) {
    while (v >= 0x80) {
      this.buf.push(Buffer.from([(v & 0x7f) | 0x80]));
      this.totalLen += 1;
      v >>>= 7;
    }
    this.buf.push(Buffer.from([v & 0x7f]));
    this.totalLen += 1;
  }

  writeTaggedFields() {
    this.writeUvarint(0);
  }

  toBuffer(): Buffer {
    return Buffer.concat(this.buf);
  }

  get length(): number {
    return this.totalLen;
  }
}

export class KafkaBinaryReader {
  private buf: Buffer;
  private offset = 0;

  constructor(data: Buffer) {
    this.buf = data;
  }

  remaining(): number {
    return this.buf.length - this.offset;
  }

  readInt8(): number {
    const v = this.buf.readInt8(this.offset);
    this.offset += 1;
    return v;
  }

  readInt16(): number {
    const v = this.buf.readInt16BE(this.offset);
    this.offset += 2;
    return v;
  }

  readInt32(): number {
    const v = this.buf.readInt32BE(this.offset);
    this.offset += 4;
    return v;
  }

  readInt64(): bigint {
    const v = this.buf.readBigInt64BE(this.offset);
    this.offset += 8;
    return v;
  }

  readString(): string {
    const len = this.readInt16();
    if (len < 0) return "";
    const s = this.buf.toString("utf-8", this.offset, this.offset + len);
    this.offset += len;
    return s;
  }

  readCompactString(): string {
    const len = this.readUvarint();
    if (len === 0) return "";
    const actualLen = len - 1;
    const s = this.buf.toString("utf-8", this.offset, this.offset + actualLen);
    this.offset += actualLen;
    return s;
  }

  readBytes(): Buffer {
    const len = this.readInt32();
    if (len < 0) return Buffer.alloc(0);
    const b = this.buf.subarray(this.offset, this.offset + len);
    this.offset += len;
    return Buffer.from(b);
  }

  readRaw(n: number): Buffer {
    if (n <= 0) return Buffer.alloc(0);
    const b = this.buf.subarray(this.offset, this.offset + n);
    this.offset += n;
    return Buffer.from(b);
  }

  readCompactBytes(): Buffer {
    const len = this.readUvarint();
    if (len === 0) return Buffer.alloc(0);
    const actualLen = len - 1;
    const b = this.buf.subarray(this.offset, this.offset + actualLen);
    this.offset += actualLen;
    return Buffer.from(b);
  }

  readUvarint(): number {
    let result = 0;
    let shift = 0;
    for (let i = 0; i < 5; i++) {
      if (this.offset >= this.buf.length) {
        return 0;
      }
      const b = this.buf.readUInt8(this.offset);
      this.offset += 1;
      result |= (b & 0x7f) << shift;
      if ((b & 0x80) === 0) break;
      shift += 7;
    }
    return result;
  }

  readBool(): boolean {
    return this.readInt8() !== 0;
  }
}

export function frameRequest(payload: Buffer): Buffer {
  const size = Buffer.alloc(4);
  size.writeInt32BE(payload.length, 0);
  return Buffer.concat([size, payload]);
}

export async function sendKafkaRequest(
  socket: any,
  payload: Buffer
): Promise<Buffer> {
  const framed = frameRequest(payload);
  socket.write(framed);

  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error("timeout")), 10000);

    const handler = (data: Buffer) => {
      clearTimeout(timeout);
      socket.off("data", handler);

      const size = data.readInt32BE(0);
      const resp = data.subarray(4, 4 + size);
      resolve(Buffer.from(resp));
    };

    socket.on("data", handler);
  });
}

export function buildApiVersionsRequest(
  clientID: string,
  version: number = 3
): Buffer {
  const w = new KafkaBinaryWriter();
  w.writeInt16(18);
  w.writeInt16(version);
  w.writeInt32(1);
  if (version >= 3) {
    w.writeCompactString(clientID);
    w.writeTaggedFields();
  } else {
    w.writeString(clientID);
  }
  return w.toBuffer();
}

export function buildDescribeTopicPartitionsRequest(
  topics: string[],
  clientID: string,
  version: number = 0
): Buffer {
  const w = new KafkaBinaryWriter();
  w.writeInt16(85);
  w.writeInt16(version);
  w.writeInt32(1);
  w.writeCompactString(clientID);
  w.writeTaggedFields();

  w.writeUvarint(topics.length + 1);
  for (const t of topics) {
    w.writeCompactString(t);
  }
  w.writeUvarint(0);
  w.writeTaggedFields();

  return w.toBuffer();
}

export function buildProduceRequest(
  topic: string,
  partition: number,
  key: Buffer,
  value: Buffer,
  clientID: string,
  version: number = 9
): Buffer {
  const w = new KafkaBinaryWriter();
  w.writeInt16(0);
  w.writeInt16(version);
  w.writeInt32(1);
  w.writeCompactString(clientID);
  w.writeTaggedFields();

  w.writeInt16(-1);
  w.writeInt32(5000);

  const recordBatch = buildRecordBatch(partition, key, value);

  w.writeUvarint(2);
  w.writeCompactString(topic);
  w.writeUvarint(2);
  w.writeInt32(partition);
  w.writeCompactBytes(recordBatch);
  w.writeTaggedFields();
  w.writeTaggedFields();
  w.writeTaggedFields();

  return w.toBuffer();
}

function buildRecordBatch(
  partition: number,
  key: Buffer,
  value: Buffer
): Buffer {
  const now = BigInt(Date.now());
  const w = new KafkaBinaryWriter();

  const recordW = new KafkaBinaryWriter();
  recordW.writeInt8(0);
  writeZigzagVarint(recordW, 0);
  writeZigzagVarint(recordW, 0);

  if (key.length === 0) {
    recordW.writeUvarint(0);
  } else {
    recordW.writeUvarint(key.length);
    recordW.appendRaw(key);
  }

  if (value.length === 0) {
    recordW.writeUvarint(0);
  } else {
    recordW.writeUvarint(value.length);
    recordW.appendRaw(value);
  }
  recordW.writeUvarint(0);

  const recordData = recordW.toBuffer();

  w.writeInt64(0n);
  w.writeInt32(0);
  w.writeInt8(2);
  w.writeInt32(0);
  w.writeInt16(0);
  w.writeInt32(0);
  w.writeInt64(now);
  w.writeInt64(now);
  w.writeInt64(-1n);
  w.writeInt16(-1);
  w.writeInt32(-1);
  w.writeInt32(1);

  const batchData = w.toBuffer();

  const lenW = new KafkaBinaryWriter();
  lenW.writeUvarint(recordData.length);
  return Buffer.concat([batchData, lenW.toBuffer(), recordData]);
}

function writeVarint(w: KafkaBinaryWriter, v: number) {
  const zigzag = (v << 1) ^ (v >> 31);
  w.writeUvarint(zigzag);
}

function writeZigzagVarint(w: KafkaBinaryWriter, v: number) {
  const zigzag = (v << 1) ^ (v >> 31);
  w.writeUvarint(zigzag);
}

export function buildFetchRequest(
  topic: string,
  partition: number,
  offset: bigint,
  maxBytes: number,
  clientID: string,
  version: number = 13
): Buffer {
  const w = new KafkaBinaryWriter();
  w.writeInt16(1);
  w.writeInt16(version);
  w.writeInt32(1);
  w.writeCompactString(clientID);
  w.writeTaggedFields();

  w.writeInt32(-1);
  w.writeInt32(500);
  w.writeInt32(1);
  w.writeInt32(maxBytes);
  w.writeInt8(0);
  w.writeInt32(0);
  w.writeInt32(0);

  w.writeUvarint(2);
  w.writeCompactString(topic);
  w.writeUvarint(2);
  w.writeInt32(partition);
  w.writeInt32(0);
  w.writeInt64(offset);
  w.writeInt32(0);
  w.writeInt64(0n);
  w.writeInt32(maxBytes);
  w.writeTaggedFields();
  w.writeTaggedFields();
  w.writeUvarint(1);
  w.writeCompactString("");
  w.writeTaggedFields();

  return w.toBuffer();
}

export async function connect(host: string = "127.0.0.1", port: number = 9092) {
  const { connect: netConnect } = await import("net");
  return new Promise<any>((resolve, reject) => {
    const socket = netConnect({ host, port }, () => resolve(socket));
    socket.on("error", reject);
    socket.setNoDelay(true);
  });
}
