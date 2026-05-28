import {
  connect,
  sendKafkaRequest,
  buildProduceRequest,
  KafkaBinaryReader,
} from "./kafka-client";

async function produce() {
  console.log("=== Produce Messages ===");
  const socket = await connect();

  const messages = [
    { key: Buffer.from("key1"), value: Buffer.from("hello world 1") },
    { key: Buffer.from("key2"), value: Buffer.from("hello world 2") },
    { key: Buffer.from("key3"), value: Buffer.from("hello world 3") },
  ];

  for (const msg of messages) {
    const req = buildProduceRequest(
      "test-topic",
      0,
      msg.key,
      msg.value,
      "test-client",
      9
    );
    const resp = await sendKafkaRequest(socket, req);

    const r = new KafkaBinaryReader(resp);
    const correlationID = r.readInt32();
    const numTopics = r.readInt32();
    console.log(`  correlationID: ${correlationID}, topics: ${numTopics}`);

    for (let i = 0; i < numTopics; i++) {
      const topicLen = r.readInt16();
      const topic = r.readCompactString();
      const numParts = r.readUvarint() - 1;
      console.log(`  topic: ${topic}, partitions: ${numParts}`);

      for (let j = 0; j < numParts; j++) {
        const pid = r.readInt32();
        const errCode = r.readInt16();
        const baseOffset = r.readInt64();
        console.log(`    partition ${pid}: offset=${baseOffset}, error=${errCode}`);
        r.readInt32();
        r.readInt64();
        r.readInt64();
        r.readUvarint();
        r.readUvarint();
      }
      r.readUvarint();
    }
    r.readUvarint();
  }

  socket.destroy();
  console.log("  Done\n");
}

produce().catch(console.error);
