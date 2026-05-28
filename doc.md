# PRD — Build Kafka-Compatible Broker in Go

# 1. Project Overview

Build a lightweight Kafka-compatible broker in Go capable of:

* accepting Kafka TCP connections
* parsing Kafka wire protocol
* supporting Produce and Fetch APIs
* persisting records to disk
* handling multiple clients concurrently

The project focuses on protocol compatibility and storage internals, not distributed clustering.

---

# 2. Goals

## Primary Goals

* Kafka wire protocol compatibility
* Append-only log storage
* Produce and Fetch support
* Topic and partition metadata
* Concurrent client handling
* Disk persistence
* Offset-based message replay

---

# 3. Non Goals

Out of scope for V1:

* replication
* Raft consensus
* consumer groups
* transactions
* exactly-once semantics
* TLS/SASL
* compression
* compaction

---

# 4. Technical Stack

| Component     | Technology        |
| ------------- | ----------------- |
| Language      | Go                |
| Networking    | net               |
| Storage       | append-only files |
| Concurrency   | goroutines        |
| Serialization | binary encoding   |

---

# 5. Core Architecture

```text id="24u6kw"
Kafka Client
     |
TCP Binary Protocol
     |
+----------------------+
| Go Broker            |
+----------------------+
| Frame Decoder        |
| Request Dispatcher   |
| API Handlers         |
| Metadata Manager     |
| Storage Engine       |
| Offset Manager       |
+----------------------+
     |
Disk
```

---

# 6. Internal Project Structure

```text id="r3x7s7"
/internal
  /broker
  /protocol
  /storage
  /metadata
  /api
  /types
```

---

# 7. Development Stages

---

# Stage 1 — Bind to a Port

Difficulty: Easy

## Objectives

Create the TCP server foundation.

## Requirements

* Listen on configurable Kafka port
* Accept TCP connections
* Handle client disconnects
* Graceful shutdown support

## Deliverables

* broker listens on port 9092
* TCP clients can connect

---

# Stage 2 — Send Correlation ID

Difficulty: Easy

## Objectives

Return valid Kafka response headers.

## Requirements

* Encode response headers
* Return correlation ID in responses
* Big endian binary encoding

## Deliverables

* client receives matching correlation ID

---

# Stage 3 — Parse Correlation ID

Difficulty: Medium

## Objectives

Decode Kafka request headers.

## Requirements

* Parse request frame size
* Parse correlation ID
* Parse client ID

## Deliverables

* broker correctly extracts request metadata

---

# Stage 4 — Parse API Version

Difficulty: Medium

## Objectives

Support Kafka API version negotiation.

## Requirements

* Parse API key
* Parse API version
* Route handlers by version

## Deliverables

* broker recognizes API/version combinations

---

# Stage 5 — Handle ApiVersions Requests

Difficulty: Hard

## Objectives

Implement Kafka capability negotiation.

## Requirements

* Handle ApiVersions API
* Return supported APIs
* Return min/max versions
* Handle unsupported versions

## Deliverables

* Kafka clients complete protocol handshake

---

# Stage 6 — Concurrent Clients

Difficulty: Medium

## Objectives

Support multiple active TCP clients.

## Requirements

* goroutine per connection
* thread-safe shared state
* connection cleanup

## Deliverables

* multiple Kafka clients connect simultaneously

---

# Stage 7 — Serial Requests

Difficulty: Medium

## Objectives

Process requests sequentially per connection.

## Requirements

* request ordering
* synchronous request processing
* request-response lifecycle management

## Deliverables

* stable single-flight request handling

---

# Stage 8 — Concurrent Requests

Difficulty: Hard

## Objectives

Support multiple in-flight requests.

## Requirements

* async request execution
* response ordering guarantees
* concurrent produce/fetch handling

## Deliverables

* multiple concurrent requests handled correctly

---

# Stage 9 — Listing Partitions

Difficulty: Medium

## Objectives

Expose topic and partition metadata.

## Requirements

* topic registry
* partition registry
* metadata storage

## Deliverables

* broker tracks topics and partitions

---

# Stage 10 — Include DescribeTopicPartitions in ApiVersions

Difficulty: Medium

## Objectives

Advertise metadata API support.

## Requirements

* include DescribeTopicPartitions API metadata
* return supported version range

## Deliverables

* clients discover metadata capabilities

---

# Stage 11 — List for an Unknown Topic

Difficulty: Medium

## Objectives

Handle missing topics correctly.

## Requirements

* return Kafka error codes
* support UNKNOWN_TOPIC_OR_PARTITION

## Deliverables

* unknown topics handled safely

---

# Stage 12 — List for a Single Partition

Difficulty: Hard

## Objectives

Return metadata for one partition.

## Requirements

* partition lookup
* metadata serialization
* response encoding

## Deliverables

* clients retrieve single partition metadata

---

# Stage 13 — List for Multiple Partitions

Difficulty: Hard

## Objectives

Return metadata for many partitions.

## Requirements

* multiple partition serialization
* batch metadata response support

## Deliverables

* multi-partition responses functional

---

# Stage 14 — List for Multiple Topics

Difficulty: Hard

## Objectives

Support multi-topic metadata discovery.

## Requirements

* multiple topic iteration
* nested metadata encoding

## Deliverables

* clients retrieve metadata for multiple topics

---

# Stage 15 — Consuming Messages

Difficulty: Medium

## Objectives

Introduce Fetch API support.

## Requirements

* fetch request parsing
* offset handling
* response batching

## Deliverables

* broker supports message consumption

---

# Stage 16 — Include Fetch in ApiVersions

Difficulty: Medium

## Objectives

Advertise Fetch API support.

## Requirements

* include Fetch API metadata
* version negotiation support

## Deliverables

* clients recognize fetch capability

---

# Stage 17 — Fetch with No Topics

Difficulty: Medium

## Objectives

Handle empty fetch requests safely.

## Requirements

* empty topic validation
* valid empty responses

## Deliverables

* broker handles empty fetch requests correctly

---

# Stage 18 — Fetch with an Unknown Topic

Difficulty: Medium

## Objectives

Handle fetches for invalid topics.

## Requirements

* topic existence validation
* Kafka error responses

## Deliverables

* unknown fetch topics handled correctly

---

# Stage 19 — Fetch with an Empty Topic

Difficulty: Medium

## Objectives

Handle malformed topic requests.

## Requirements

* empty string validation
* protocol-safe error handling

## Deliverables

* invalid topic names rejected safely

---

# Stage 20 — Fetch Single Message from Disk

Difficulty: Hard

## Objectives

Read persisted messages.

## Requirements

* append-only storage
* offset-based lookup
* disk reads

## Deliverables

* single message fetch from persisted log

---

# Stage 21 — Fetch Multiple Messages from Disk

Difficulty: Hard

## Objectives

Support batched consumption.

## Requirements

* sequential offset reads
* multi-record batching
* EOF handling

## Deliverables

* multi-message fetch functional

---

# Stage 22 — Producing Messages

Difficulty: Medium

## Objectives

Introduce Produce API support.

## Requirements

* produce request parsing
* record validation
* partition routing

## Deliverables

* broker accepts produce requests

---

# Stage 23 — Include Produce in ApiVersions

Difficulty: Easy

## Objectives

Advertise Produce API support.

## Requirements

* include Produce API metadata
* supported version range

## Deliverables

* clients recognize produce capability

---

# Stage 24 — Respond for Invalid Topic or Partition

Difficulty: Medium

## Objectives

Handle invalid routing safely.

## Requirements

* topic existence validation
* partition validation
* Kafka protocol error codes

## Deliverables

* invalid produce targets rejected correctly

---

# Stage 25 — Respond for Valid Topic and Partition

Difficulty: Medium

## Objectives

Accept valid produce targets.

## Requirements

* partition lookup
* offset assignment
* success response encoding

## Deliverables

* successful produce acknowledgements

---

# Stage 26 — Produce a Single Record

Difficulty: Hard

## Objectives

Persist one Kafka record.

## Requirements

* append-only writes
* offset persistence
* disk durability

## Deliverables

* single record durable on disk

---

# Stage 27 — Produce Multiple Records

Difficulty: Hard

## Objectives

Support batched writes.

## Requirements

* record batch handling
* sequential append
* batch offset tracking

## Deliverables

* multi-record produce functional

---

# Stage 28 — Produce to Multiple Partitions

Difficulty: Easy

## Objectives

Route records across partitions.

## Requirements

* partition routing
* multi-partition writes

## Deliverables

* produce across partitions functional

---

# Stage 29 — Produce to Multiple Partitions of Multiple Topics

Difficulty: Easy

## Objectives

Support fully nested produce requests.

## Requirements

* multi-topic routing
* nested request iteration
* batch response generation

## Deliverables

* full multi-topic produce support

---

# 8. Missing Foundational Systems

These systems are mandatory even if not visible in roadmap stages.

---

# 8.1 Frame Decoder

## Requirements

* request size parsing
* safe frame boundaries
* partial packet handling

---

# 8.2 Binary Encoder/Decoder Layer

## Requirements

* centralized binary parsing
* reusable protocol helpers
* compact type support

---

# 8.3 Kafka Error Code System

## Requirements

* protocol-compliant error codes
* typed broker errors

---

# 8.4 Offset Manager

## Requirements

* monotonic offsets
* persistent offset tracking

---

# 8.5 Log Segment System

## Requirements

* rolling log files
* scalable storage layout
* segment indexing

---

# 9. Storage Layout

```text id="eqarfv"
data/
  topic-a/
    0.log
    1.log
  topic-b/
    0.log
```

---

# 10. Success Criteria

Project is successful if:

* existing Kafka clients connect successfully
* Produce requests persist records
* Fetch requests replay records
* offsets remain stable after restart
* multiple concurrent clients work correctly
* protocol responses are Kafka-compatible

---
