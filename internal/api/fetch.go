package api

import (
	"encoding/binary"
	"log"

	"github.com/build-your-own/kafka-broker/internal/metadata"
	"github.com/build-your-own/kafka-broker/internal/protocol"
	"github.com/build-your-own/kafka-broker/internal/storage"
	"github.com/build-your-own/kafka-broker/internal/types"
)

type fetchPartitionReq struct {
	partitionID int32
	fetchOffset int64
	maxBytes    int32
}

type fetchTopicReq struct {
	name       string
	partitions []fetchPartitionReq
}

type FetchHandler struct {
	storage  *storage.StorageEngine
	metadata *metadata.MetadataManager
}

func NewFetchHandler(se *storage.StorageEngine, mm *metadata.MetadataManager) *FetchHandler {
	return &FetchHandler{storage: se, metadata: mm}
}

func (h *FetchHandler) Handle(r *protocol.Reader, header *types.RequestHeader) []byte {
	if header.APIVersion >= 12 {
		return h.handleV12(r, header)
	}
	return h.handleLegacy(r, header)
}

func (h *FetchHandler) handleV12(r *protocol.Reader, header *types.RequestHeader) []byte {
	_, _ = r.ReadInt32()
	_, _ = r.ReadInt32()
	_, _ = r.ReadInt32()

	var topics []fetchTopicReq

	_, _ = r.ReadCompactArray(func() error {
		topicName, _ := r.ReadCompactString()
		ft := fetchTopicReq{name: topicName}
		_, _ = r.ReadCompactArray(func() error {
			pid, _ := r.ReadInt32()
			offset, _ := r.ReadInt64()
			_, _ = r.ReadInt32()
			maxBytes, _ := r.ReadInt32()
			ft.partitions = append(ft.partitions, fetchPartitionReq{
				partitionID: pid,
				fetchOffset: offset,
				maxBytes:    maxBytes,
			})
			return nil
		})
		_, _ = r.ReadUvarint()
		topics = append(topics, ft)
		return nil
	})
	_, _ = r.ReadUvarint()

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrNone))
	w.WriteInt32(0)

	if len(topics) == 0 {
		w.WriteCompactArrayLen(0)
		w.WriteTaggedFields()
		return w.PrependLength()
	}

	w.WriteCompactArrayLen(len(topics))
	for _, topic := range topics {
		h.encodeTopicV12(w, topic, header)
	}

	w.WriteTaggedFields()
	return w.PrependLength()
}

func (h *FetchHandler) handleLegacy(r *protocol.Reader, header *types.RequestHeader) []byte {
	_, _ = r.ReadInt32()
	_, _ = r.ReadInt32()
	_, _ = r.ReadInt32()

	var topics []fetchTopicReq

	_, _ = r.ReadArray(func() error {
		topicName, _ := r.ReadString()
		ft := fetchTopicReq{name: topicName}
		_, _ = r.ReadArray(func() error {
			pid, _ := r.ReadInt32()
			offset, _ := r.ReadInt64()
			maxBytes, _ := r.ReadInt32()
			ft.partitions = append(ft.partitions, fetchPartitionReq{
				partitionID: pid,
				fetchOffset: offset,
				maxBytes:    maxBytes,
			})
			return nil
		})
		topics = append(topics, ft)
		return nil
	})

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrNone))

	if len(topics) == 0 {
		w.WriteArrayLen(0)
		return w.PrependLength()
	}

	w.WriteArrayLen(int32(len(topics)))
	for _, topic := range topics {
		h.encodeTopicLegacy(w, topic)
	}

	return w.PrependLength()
}

func (h *FetchHandler) encodeTopicV12(w *protocol.Writer, topic fetchTopicReq, header *types.RequestHeader) {
	w.WriteCompactString(topic.name)

	if !h.metadata.TopicExists(topic.name) || topic.name == "" {
		w.WriteCompactArrayLen(len(topic.partitions))
		for _, p := range topic.partitions {
			w.WriteInt32(p.partitionID)
			w.WriteInt16(int16(types.ErrUnknownTopicOrPartition))
			w.WriteInt64(0)
			w.WriteInt64(0)
			w.WriteInt64(0)
			w.WriteInt64(0)
			w.WriteCompactBytes(nil)
			w.WriteTaggedFields()
		}
		w.WriteTaggedFields()
		return
	}

	w.WriteCompactArrayLen(len(topic.partitions))
	for _, p := range topic.partitions {
		records := h.fetchRecords(topic.name, p.partitionID, p.fetchOffset, p.maxBytes)
		w.WriteInt32(p.partitionID)
		w.WriteInt16(int16(types.ErrNone))
		w.WriteInt64(p.fetchOffset)
		w.WriteInt64(0)
		w.WriteInt64(0)
		w.WriteInt64(0)

		if len(records) > 0 {
			w.WriteCompactBytes(h.encodeRecordBatch(records))
		} else {
			w.WriteCompactBytes(nil)
		}

		w.WriteTaggedFields()
	}
	w.WriteTaggedFields()
}

func (h *FetchHandler) encodeTopicLegacy(w *protocol.Writer, topic fetchTopicReq) {
	w.WriteString(topic.name)

	if !h.metadata.TopicExists(topic.name) || topic.name == "" {
		w.WriteArrayLen(int32(len(topic.partitions)))
		for _, p := range topic.partitions {
			w.WriteInt32(p.partitionID)
			w.WriteInt16(int16(types.ErrUnknownTopicOrPartition))
			w.WriteInt64(0)
			w.WriteInt32(0)
		}
		return
	}

	w.WriteArrayLen(int32(len(topic.partitions)))
	for _, p := range topic.partitions {
		records := h.fetchRecords(topic.name, p.partitionID, p.fetchOffset, p.maxBytes)
		w.WriteInt32(p.partitionID)
		w.WriteInt16(int16(types.ErrNone))
		w.WriteInt64(p.fetchOffset)

		if len(records) > 0 {
			w.WriteBytes(h.encodeRecordBatch(records))
		} else {
			w.WriteInt32(0)
		}
	}
}

func (h *FetchHandler) fetchRecords(topicName string, partitionID int32, offset int64, maxBytes int32) []types.Record {
	partition, kerr := h.metadata.GetPartition(topicName, partitionID)
	if kerr != types.ErrNone {
		log.Printf("fetch: unknown partition %s/%d", topicName, partitionID)
		return nil
	}

	logEntry, err := h.storage.GetOrCreateLog(topicName, partition.PartitionID)
	if err != nil {
		log.Printf("fetch: failed to get log for %s/%d: %v", topicName, partitionID, err)
		return nil
	}

	records, err := logEntry.Read(offset, maxBytes)
	if err != nil {
		log.Printf("fetch: read error for %s/%d: %v", topicName, partitionID, err)
		return nil
	}

	return records
}

func (h *FetchHandler) encodeRecordBatch(records []types.Record) []byte {
	w := protocol.NewWriter()

	baseOffset := records[0].Offset
	lastOffsetDelta := int32(len(records) - 1)
	baseTimestamp := records[0].Timestamp

	var recordData []byte
	for i, rec := range records {
		recordData = append(recordData, encodeSingleRecord(rec, int32(i))...)
	}

	w.WriteInt64(baseOffset)
	w.WriteInt32(0)
	w.WriteInt8(2)
	bw := protocol.NewWriter()
	bw.WriteUint32(0)
	w.AppendRaw(bw.Bytes())
	w.WriteInt16(0)
	w.WriteInt32(lastOffsetDelta)
	w.WriteInt64(baseTimestamp)
	w.WriteInt64(baseTimestamp)
	w.WriteInt64(-1)
	w.WriteInt16(-1)
	w.WriteInt32(-1)
	w.WriteInt32(int32(len(records)))
	w.AppendRaw(recordData)

	return w.Bytes()
}

func encodeSingleRecord(r types.Record, offsetDelta int32) []byte {
	w := protocol.NewWriter()
	w.WriteInt8(0)
	w.WriteInt64(r.Timestamp)
	w.WriteInt32(offsetDelta)

	keyLen := len(r.Key)
	if keyLen == 0 {
		w.WriteInt8(-1)
	} else {
		varintEncode(w, uint64(keyLen))
		w.AppendRaw(r.Key)
	}

	valLen := len(r.Value)
	if valLen == 0 {
		w.WriteInt8(-1)
	} else {
		varintEncode(w, uint64(valLen))
		w.AppendRaw(r.Value)
	}

	varintEncode(w, 0)

	inner := w.Bytes()
	outer := protocol.NewWriter()
	varintEncode(outer, uint64(len(inner)))
	outer.AppendRaw(inner)
	return outer.Bytes()
}

func varintEncode(w *protocol.Writer, v uint64) {
	for v >= 0x80 {
		w.WriteInt8(int8(v | 0x80))
		v >>= 7
	}
	w.WriteInt8(int8(v))
}

func putUint32(b []byte, v uint32) {
	binary.BigEndian.PutUint32(b, v)
}
