package api

import (
	"log"
	"time"

	"github.com/build-your-own/kafka-broker/internal/metadata"
	"github.com/build-your-own/kafka-broker/internal/protocol"
	"github.com/build-your-own/kafka-broker/internal/storage"
	"github.com/build-your-own/kafka-broker/internal/types"
)

type producePartitionReq struct {
	partitionID int32
	records     []types.Record
}

type produceTopicReq struct {
	name       string
	partitions []producePartitionReq
}

type ProduceHandler struct {
	storage  *storage.StorageEngine
	metadata *metadata.MetadataManager
}

func NewProduceHandler(se *storage.StorageEngine, mm *metadata.MetadataManager) *ProduceHandler {
	return &ProduceHandler{storage: se, metadata: mm}
}

func (h *ProduceHandler) Handle(r *protocol.Reader, header *types.RequestHeader) []byte {
	if header.APIVersion >= 3 {
		return h.handleV3(r, header)
	}
	return h.handleLegacy(r, header)
}

func (h *ProduceHandler) handleV3(r *protocol.Reader, header *types.RequestHeader) []byte {
	acks, _ := r.ReadInt16()
	_, _ = r.ReadInt32()

	var topics []produceTopicReq

	_, _ = r.ReadCompactArray(func() error {
		topicName, _ := r.ReadCompactString()
		pt := produceTopicReq{name: topicName}
		_, _ = r.ReadCompactArray(func() error {
			pid, _ := r.ReadInt32()
			recordBytes, _ := r.ReadCompactBytes()
			records := h.parseRecordBatch(recordBytes)
			pt.partitions = append(pt.partitions, producePartitionReq{
				partitionID: pid,
				records:     records,
			})
			return nil
		})
		_, _ = r.ReadUvarint()
		topics = append(topics, pt)
		return nil
	})
	_, _ = r.ReadUvarint()

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)

	results := h.processTopics(topics, acks)

	w.WriteCompactArrayLen(len(results))
	for _, topicRes := range results {
		w.WriteCompactString(topicRes.name)
		w.WriteCompactArrayLen(len(topicRes.partitions))
		for _, pRes := range topicRes.partitions {
			w.WriteInt32(pRes.partitionID)
			w.WriteInt16(int16(pRes.errCode))
			w.WriteInt64(pRes.baseOffset)
			w.WriteInt32(0)
			w.WriteInt64(0)
			w.WriteInt64(0)
			w.WriteCompactArrayLen(0)
			w.WriteTaggedFields()
		}
		w.WriteTaggedFields()
	}

	w.WriteTaggedFields()
	return w.PrependLength()
}

func (h *ProduceHandler) handleLegacy(r *protocol.Reader, header *types.RequestHeader) []byte {
	acks, _ := r.ReadInt16()
	timeoutMs, _ := r.ReadInt32()
	_ = timeoutMs

	var topics []produceTopicReq

	_, _ = r.ReadArray(func() error {
		topicName, _ := r.ReadString()
		pt := produceTopicReq{name: topicName}
		_, _ = r.ReadArray(func() error {
			pid, _ := r.ReadInt32()
			recordBytes, _ := r.ReadBytesByLength()
			records := h.parseRecordBatch(recordBytes)
			pt.partitions = append(pt.partitions, producePartitionReq{
				partitionID: pid,
				records:     records,
			})
			return nil
		})
		topics = append(topics, pt)
		return nil
	})

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)

	results := h.processTopics(topics, acks)

	w.WriteArrayLen(int32(len(results)))
	for _, topicRes := range results {
		w.WriteString(topicRes.name)
		w.WriteArrayLen(int32(len(topicRes.partitions)))
		for _, pRes := range topicRes.partitions {
			w.WriteInt32(pRes.partitionID)
			w.WriteInt16(int16(pRes.errCode))
			w.WriteInt64(pRes.baseOffset)
		}
	}

	if header.APIVersion >= 1 {
		w.WriteInt32(int32(len(results)))
	}

	return w.PrependLength()
}

type producePartitionResult struct {
	partitionID int32
	errCode     types.KError
	baseOffset  int64
}

type produceTopicResult struct {
	name       string
	partitions []producePartitionResult
}

func (h *ProduceHandler) processTopics(topics []produceTopicReq, acks int16) []produceTopicResult {
	var results []produceTopicResult

	for _, topic := range topics {
		topicRes := produceTopicResult{name: topic.name}

		if !h.metadata.TopicExists(topic.name) {
			for _, p := range topic.partitions {
				topicRes.partitions = append(topicRes.partitions, producePartitionResult{
					partitionID: p.partitionID,
					errCode:     types.ErrUnknownTopicOrPartition,
					baseOffset:  -1,
				})
			}
			results = append(results, topicRes)
			continue
		}

		for _, p := range topic.partitions {
			baseOffset, errCode := h.writePartition(topic.name, p.partitionID, p.records, acks)
			topicRes.partitions = append(topicRes.partitions, producePartitionResult{
				partitionID: p.partitionID,
				errCode:     errCode,
				baseOffset:  baseOffset,
			})
		}

		results = append(results, topicRes)
	}

	return results
}

func (h *ProduceHandler) writePartition(topicName string, partitionID int32, records []types.Record, acks int16) (int64, types.KError) {
	_, kerr := h.metadata.GetPartition(topicName, partitionID)
	if kerr != types.ErrNone {
		return -1, kerr
	}

	logEntry, err := h.storage.GetOrCreateLog(topicName, partitionID)
	if err != nil {
		log.Printf("produce: failed to get log %s/%d: %v", topicName, partitionID, err)
		return -1, types.ErrUnknownServerError
	}

	var baseOffset int64 = -1
	for i, rec := range records {
		if rec.Timestamp == 0 {
			rec.Timestamp = time.Now().UnixMilli()
		}

		offset, err := logEntry.Append(&rec)
		if err != nil {
			log.Printf("produce: append failed %s/%d: %v", topicName, partitionID, err)
			if i == 0 {
				return -1, types.ErrUnknownServerError
			}
			return baseOffset, types.ErrNone
		}

		if i == 0 {
			baseOffset = offset
		}
	}

	if acks == 0 {
		return 0, types.ErrNone
	}

	return baseOffset, types.ErrNone
}

func (h *ProduceHandler) parseRecordBatch(data []byte) []types.Record {
	if len(data) == 0 {
		return nil
	}

	reader := protocol.NewReader(data)
	baseOffset, err := reader.ReadInt64()
	if err != nil {
		return nil
	}
	_, _ = reader.ReadInt32()
	magic, err := reader.ReadInt8()
	if err != nil {
		return nil
	}
	_ = magic

	crc, _ := reader.ReadInt32()
	attrs, _ := reader.ReadInt16()
	lastOffsetDelta, _ := reader.ReadInt32()
	baseTimestamp, _ := reader.ReadInt64()
	maxTimestamp, _ := reader.ReadInt64()
	producerID, _ := reader.ReadInt64()
	producerEpoch, _ := reader.ReadInt16()
	baseSequence, _ := reader.ReadInt32()

	numRecords, _ := reader.ReadInt32()

	_ = crc
	_ = attrs
	_ = lastOffsetDelta
	_ = maxTimestamp
	_ = producerID
	_ = producerEpoch
	_ = baseSequence

	records := make([]types.Record, 0, numRecords)
	for i := int32(0); i < numRecords; i++ {
		rec := h.parseRecord(reader)
		if rec != nil {
			rec.Offset = baseOffset + int64(i)
			if rec.Timestamp == 0 {
				rec.Timestamp = baseTimestamp
			}
			records = append(records, *rec)
		}
	}

	return records
}

func (h *ProduceHandler) parseRecord(r *protocol.Reader) *types.Record {
	innerLen, err := r.ReadUvarint()
	if err != nil {
		return nil
	}

	if innerLen == 0 || r.Remaining() < int(innerLen) {
		return nil
	}

	attrs, _ := r.ReadInt8()
	_ = attrs
	tsDelta, _ := readerReadVarint(r)
	offsetDelta, _ := readerReadVarint(r)
	_ = offsetDelta

	keyLen, _ := r.ReadUvarint()
	var key []byte
	if keyLen > 0 && r.Remaining() >= int(keyLen) {
		key, _ = r.ReadBytes(int(keyLen))
	}

	valLen, _ := r.ReadUvarint()
	var val []byte
	if valLen > 0 && r.Remaining() >= int(valLen) {
		val, _ = r.ReadBytes(int(valLen))
	}

	numHeaders, _ := r.ReadUvarint()
	headers := make([]types.RecordHeader, 0, numHeaders)
	for i := uint32(0); i < numHeaders; i++ {
		hKeyLen, _ := r.ReadUvarint()
		var hKey string
		if hKeyLen > 0 && r.Remaining() >= int(hKeyLen) {
			hb, _ := r.ReadBytes(int(hKeyLen))
			hKey = string(hb)
		}
		hValLen, _ := r.ReadUvarint()
		var hVal []byte
		if hValLen > 0 && r.Remaining() >= int(hValLen) {
			hVal, _ = r.ReadBytes(int(hValLen))
		}
		headers = append(headers, types.RecordHeader{Key: hKey, Value: hVal})
	}

	return &types.Record{
		Timestamp: tsDelta,
		Key:       key,
		Value:     val,
		Headers:   headers,
	}
}

func readerReadVarint(r *protocol.Reader) (int64, error) {
	u, err := r.ReadUvarint()
	if err != nil {
		return 0, err
	}
	v := int64(u >> 1)
	if u&1 != 0 {
		v = ^v
	}
	return v, nil
}
