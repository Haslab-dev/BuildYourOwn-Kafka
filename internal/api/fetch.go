package api

import (
	"github.com/build-your-own/kafka-broker/internal/metadata"
	"github.com/build-your-own/kafka-broker/internal/protocol"
	"github.com/build-your-own/kafka-broker/internal/storage"
	"github.com/build-your-own/kafka-broker/internal/types"
)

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
	maxWait, _ := r.ReadInt32()
	_, _ = r.ReadInt32()
	_ = maxWait

	numTopics, _ := r.ReadCompactArray(func() error { return nil })
	_, _ = r.ReadUvarint()

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrNone))
	w.WriteInt32(0)

	if numTopics == 0 {
		w.WriteCompactArrayLen(0)
		w.WriteTaggedFields()
		return w.PrependLength()
	}

	w.WriteCompactArrayLen(0)
	w.WriteTaggedFields()
	return w.PrependLength()
}

func (h *FetchHandler) handleLegacy(r *protocol.Reader, header *types.RequestHeader) []byte {
	replicaID, _ := r.ReadInt32()
	_ = replicaID
	maxWait, _ := r.ReadInt32()
	_ = maxWait
	minBytes, _ := r.ReadInt32()
	_ = minBytes

	var numTopics int32
	numTopics, _ = r.ReadArray(func() error { return nil })

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrNone))

	if numTopics == 0 {
		w.WriteArrayLen(0)
		return w.PrependLength()
	}

	w.WriteArrayLen(0)
	return w.PrependLength()
}

func (h *FetchHandler) fetchForTopic(topicName string, fetchOffset int64, maxBytes int32, header *types.RequestHeader) []byte {
	if !h.metadata.TopicExists(topicName) {
		w := protocol.NewWriter()
		w.WriteInt16(int16(types.ErrUnknownTopicOrPartition))
		w.WriteInt32(0)
		w.WriteInt64(0)
		return w.Bytes()
	}

	w := protocol.NewWriter()

	if header.APIVersion >= 12 {
		w.WriteCompactString(topicName)
		w.WriteCompactArrayLen(1)
		w.WriteInt32(0)
		w.WriteInt16(int16(types.ErrNone))
		w.WriteInt64(fetchOffset)
		w.WriteInt64(0)
		w.WriteInt64(0)
		w.WriteCompactArrayLen(0)
		w.WriteTaggedFields()
	} else {
		w.WriteString(topicName)
		w.WriteArrayLen(1)
		w.WriteInt32(0)
		w.WriteInt16(int16(types.ErrNone))
		w.WriteInt64(fetchOffset)
		w.WriteInt32(0)
	}

	return w.Bytes()
}
