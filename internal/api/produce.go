package api

import (
	"github.com/build-your-own/kafka-broker/internal/metadata"
	"github.com/build-your-own/kafka-broker/internal/protocol"
	"github.com/build-your-own/kafka-broker/internal/storage"
	"github.com/build-your-own/kafka-broker/internal/types"
)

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
	_ = acks
	timeoutMs, _ := r.ReadInt32()
	_ = timeoutMs

	numTopics, _ := r.ReadCompactArray(func() error { return nil })
	_, _ = r.ReadUvarint()

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)

	if numTopics == 0 {
		w.WriteArrayLen(0)
		w.WriteTaggedFields()
		return w.PrependLength()
	}

	w.WriteArrayLen(0)
	w.WriteTaggedFields()
	return w.PrependLength()
}

func (h *ProduceHandler) handleLegacy(r *protocol.Reader, header *types.RequestHeader) []byte {
	acks, _ := r.ReadInt16()
	_ = acks
	timeoutMs, _ := r.ReadInt32()
	_ = timeoutMs

	var numTopics int32
	numTopics, _ = r.ReadArray(func() error { return nil })

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)

	if numTopics == 0 {
		w.WriteArrayLen(0)
		return w.PrependLength()
	}

	w.WriteArrayLen(0)
	return w.PrependLength()
}
