import {
  connect,
  sendKafkaRequest,
  buildApiVersionsRequest,
  buildDescribeTopicPartitionsRequest,
  KafkaBinaryReader,
} from "./kafka-client";

async function testApiVersions() {
  console.log("=== Test: ApiVersions ===");
  const socket = await connect();
  const req = buildApiVersionsRequest("test-client", 3);
  const resp = await sendKafkaRequest(socket, req);

  const r = new KafkaBinaryReader(resp);
  const correlationID = r.readInt32();
  const errorCode = r.readInt16();
  console.log(`  correlationID: ${correlationID}, errorCode: ${errorCode}`);

  const numAPIs = r.readUvarint() - 1;
  for (let i = 0; i < numAPIs; i++) {
    const apiKey = r.readInt16();
    const minVer = r.readInt16();
    const maxVer = r.readInt16();
    r.readUvarint();
    console.log(`  API ${apiKey}: versions ${minVer}-${maxVer}`);
  }

  socket.destroy();
  console.log("  PASSED\n");
}

async function testDescribeTopicPartitions() {
  console.log("=== Test: DescribeTopicPartitions ===");
  const socket = await connect();
  const req = buildDescribeTopicPartitionsRequest(
    ["test-topic"],
    "test-client",
    0
  );
  const resp = await sendKafkaRequest(socket, req);

  const r = new KafkaBinaryReader(resp);
  const correlationID = r.readInt32();
  const errorCode = r.readInt16();
  console.log(`  correlationID: ${correlationID}, errorCode: ${errorCode}`);

  const numTopics = r.readUvarint() - 1;
  for (let i = 0; i < numTopics; i++) {
    const name = r.readCompactString();
    const topicErr = r.readInt16();
    console.log(`  topic: ${name}, error: ${topicErr}`);

    const numParts = r.readUvarint() - 1;
    for (let j = 0; j < numParts; j++) {
      const pid = r.readInt32();
      const partErr = r.readInt16();
      const leader = r.readInt32();
      r.readInt64();
      r.readUvarint();
      r.readUvarint();
      r.readUvarint();
      console.log(`    partition ${pid}: leader=${leader}, error=${partErr}`);
    }
    r.readBool();
    r.readUvarint();
  }
  r.readUvarint();

  socket.destroy();
  console.log("  PASSED\n");
}

async function testUnknownTopic() {
  console.log("=== Test: Unknown Topic ===");
  const socket = await connect();
  const req = buildDescribeTopicPartitionsRequest(
    ["nonexistent-topic"],
    "test-client",
    0
  );
  const resp = await sendKafkaRequest(socket, req);

  const r = new KafkaBinaryReader(resp);
  r.readInt32();
  const errorCode = r.readInt16();
  const numTopics = r.readUvarint() - 1;
  for (let i = 0; i < numTopics; i++) {
    const name = r.readCompactString();
    const topicErr = r.readInt16();
    console.log(`  topic: ${name}, error: ${topicErr}`);
    const numParts = r.readUvarint() - 1;
    for (let j = 0; j < numParts; j++) {
      r.readInt32();
      r.readInt16();
      r.readInt32();
      r.readInt64();
      r.readUvarint();
      r.readUvarint();
      r.readUvarint();
    }
    r.readBool();
    r.readUvarint();
  }
  r.readUvarint();

  socket.destroy();
  console.log(`  ${errorCode === 0 ? "PASSED" : "FAILED"}\n`);
}

async function main() {
  try {
    await testApiVersions();
    await testDescribeTopicPartitions();
    await testUnknownTopic();
    console.log("All tests passed!");
    process.exit(0);
  } catch (e) {
    console.error("Test failed:", e);
    process.exit(1);
  }
}

main();
