package api

import (
	"log"

	"github.com/build-your-own/kafka-broker/internal/metadata"
	"github.com/build-your-own/kafka-broker/internal/protocol"
	"github.com/build-your-own/kafka-broker/internal/storage"
	"github.com/build-your-own/kafka-broker/internal/types"
)

type DescribeTopicPartitionsHandler struct {
	metadata *metadata.MetadataManager
	storage  *storage.StorageEngine
}

func NewDescribeTopicPartitionsHandler(mm *metadata.MetadataManager, se *storage.StorageEngine) *DescribeTopicPartitionsHandler {
	return &DescribeTopicPartitionsHandler{metadata: mm, storage: se}
}

func (h *DescribeTopicPartitionsHandler) Handle(r *protocol.Reader, header *types.RequestHeader) []byte {
	if header.APIVersion >= 3 {
		return h.handleV3(r, header)
	}
	return h.handleLegacy(r, header)
}

func (h *DescribeTopicPartitionsHandler) handleV3(r *protocol.Reader, header *types.RequestHeader) []byte {
	numTopics, err := r.ReadCompactArray(func() error { return nil })
	_, _ = r.ReadUvarint()
	_, _ = r.ReadUvarint()

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrNone))

	if err != nil || numTopics == 0 {
		w.WriteCompactArrayLen(0)
		w.WriteTaggedFields()
		return w.PrependLength()
	}

	w.WriteCompactArrayLen(0)
	w.WriteTaggedFields()
	return w.PrependLength()
}

func (h *DescribeTopicPartitionsHandler) handleLegacy(r *protocol.Reader, header *types.RequestHeader) []byte {
	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrNone))
	w.WriteArrayLen(0)
	return w.PrependLength()
}

func (h *DescribeTopicPartitionsHandler) handleTopic(topicName string, header *types.RequestHeader) []byte {
	topic, ok := h.metadata.GetTopic(topicName)
	if !ok {
		log.Printf("unknown topic: %s", topicName)
		return nil
	}

	w := protocol.NewWriter()

	if header.APIVersion >= 3 {
		w.WriteCompactString(topic.Name)
		w.WriteInt16(int16(types.ErrNone))
		w.WriteCompactArrayLen(len(topic.Partitions))
		for pid := int32(0); pid < int32(len(topic.Partitions)); pid++ {
			partition, kerr := h.metadata.GetPartition(topic.Name, pid)
			if kerr != types.ErrNone {
				continue
			}
			w.WriteInt32(partition.PartitionID)
			w.WriteInt16(int16(types.ErrNone))
			w.WriteInt32(partition.Leader)

			logEntry, err := h.storage.GetOrCreateLog(topic.Name, partition.PartitionID)
			if err == nil {
				w.WriteInt64(logEntry.NextOffset())
			} else {
				w.WriteInt64(0)
			}

			w.WriteCompactArrayLen(0)
			w.WriteCompactArrayLen(0)
			w.WriteTaggedFields()
		}
		w.WriteBool(false)
		w.WriteTaggedFields()
	} else {
		w.WriteString(topic.Name)
		w.WriteInt16(int16(types.ErrNone))
		w.WriteArrayLen(int32(len(topic.Partitions)))
		for pid := int32(0); pid < int32(len(topic.Partitions)); pid++ {
			partition, kerr := h.metadata.GetPartition(topic.Name, pid)
			if kerr != types.ErrNone {
				continue
			}
			w.WriteInt32(partition.PartitionID)
			w.WriteInt16(int16(types.ErrNone))
			w.WriteInt32(partition.Leader)
		}
	}

	return w.Bytes()
}
