import { Buffer } from 'node:buffer'
import {
  connect,
  sendKafkaRequest,
  buildFetchRequest,
  KafkaBinaryReader,
} from "./kafka-client";

async function fetch() {
  console.log("=== Fetch Messages ===");
  const socket = await connect();

  const req = buildFetchRequest(
    "test-topic",
    0,
    0n,
    1048576,
    "test-client",
    13
  );
  const resp = await sendKafkaRequest(socket, req);

  const r = new KafkaBinaryReader(resp);
  const correlationID = r.readInt32();
  const errorCode = r.readInt16();
  r.readInt32();

  console.log(`  correlationID: ${correlationID}, error: ${errorCode}`);

  const numTopics = r.readUvarint() - 1;
  for (let i = 0; i < numTopics; i++) {
    const topic = r.readCompactString();
    const numParts = r.readUvarint() - 1;
    console.log(`  topic: ${topic}`);

    for (let j = 0; j < numParts; j++) {
      const pid = r.readInt32();
      const errCode = r.readInt16();
      r.readInt64();
      r.readInt64();
      r.readInt64();
      r.readInt64();

      const batchData = r.readCompactBytes();
      console.log(`  partition ${pid}: error=${errCode}, batchLen=${batchData?.length ?? 0}`);

      if (batchData && batchData.length > 0) {
        const parsed = parseRecordBatch(batchData);
        for (const rec of parsed) {
          console.log(`    [${rec.offset}] key="${rec.key}" value="${rec.value}"`);
        }
      }
      r.readUvarint();
    }
    r.readUvarint();
  }
  r.readUvarint();

  socket.destroy();
  console.log("  Done\n");
}

interface ParsedRecord {
  offset: bigint;
  key: string;
  value: string;
}

function readZigzag(reader: KafkaBinaryReader): number {
  const raw = reader.readUvarint();
  return (raw >>> 1) ^ -(raw & 1);
}

function readZigzagBig(reader: KafkaBinaryReader): bigint {
  const raw = reader.readUvarint();
  return BigInt((raw >>> 1) ^ -(raw & 1));
}

function parseRecordBatch(data: Buffer): ParsedRecord[] {
  const br = new KafkaBinaryReader(data);
  const baseOffset = br.readInt64();
  br.readInt32();
  br.readInt8();
  br.readInt32();
  br.readInt16();
  const lastOffsetDelta = br.readInt32();
  const baseTimestamp = br.readInt64();
  br.readInt64();
  br.readInt64();
  br.readInt16();
  br.readInt32();
  const numRecords = br.readInt32();

  const records: ParsedRecord[] = [];
  for (let i = 0; i < numRecords; i++) {
    const innerLenRaw = br.readUvarint();
    const innerLen = (innerLenRaw >>> 1) ^ -(innerLenRaw & 1);
    if (innerLen <= 0 || br.remaining() < innerLen) break;

    br.readInt8();
    const tsDelta = readZigzagBig(br);
    const offsetDelta = readZigzag(br);

    const keyLenSigned = readZigzag(br);
    let key = "";
    if (keyLenSigned >= 0) {
      key = br.readRaw(keyLenSigned).toString("utf-8");
    }

    const valLenSigned = readZigzag(br);
    let value = "";
    if (valLenSigned >= 0) {
      value = br.readRaw(valLenSigned).toString("utf-8");
    }

    const numHeaders = readZigzag(br);
    for (let h = 0; h < numHeaders; h++) {
      const hkLen = readZigzag(br);
      if (hkLen >= 0) br.readRaw(hkLen);
      const hvLen = readZigzag(br);
      if (hvLen >= 0) br.readRaw(hvLen);
    }

    records.push({
      offset: baseOffset + BigInt(offsetDelta),
      key,
      value,
    });
  }

  return records;
}

fetch().catch(console.error);
