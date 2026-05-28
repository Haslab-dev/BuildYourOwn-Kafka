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
        const br = new KafkaBinaryReader(batchData);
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

        console.log(`    baseOffset=${baseOffset}, records=${numRecords}, lastDelta=${lastOffsetDelta}`);

        for (let k = 0; k < numRecords; k++) {
          const recLen = br.readUvarint();
          br.readInt8();
          const ts = br.readInt64();
          const offsetDelta = br.readInt32();

          const keyLen = br.readUvarint() - 1;
          let key = "";
          if (keyLen > 0) key = br.readBytes(keyLen).toString();

          const valLen = br.readUvarint() - 1;
          let value = "";
          if (valLen > 0) value = br.readBytes(valLen).toString();

          console.log(`    [${baseOffset + BigInt(offsetDelta)}] key="${key}" value="${value}" ts=${ts}`);
          br.readUvarint();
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

fetch().catch(console.error);
