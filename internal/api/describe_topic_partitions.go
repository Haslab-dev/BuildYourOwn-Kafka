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
	return h.handleV0(r, header)
}

func (h *DescribeTopicPartitionsHandler) handleV3(r *protocol.Reader, header *types.RequestHeader) []byte {
	type topicReq struct {
		name string
	}
	var topics []topicReq

	numTopics, _ := r.ReadCompactArray(func() error {
		name, err := r.ReadCompactString()
		if err != nil {
			return err
		}
		topics = append(topics, topicReq{name: name})
		return nil
	})

	_, _ = r.ReadUvarint()
	_, _ = r.ReadUvarint()

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrNone))

	if numTopics == 0 {
		allTopics := h.metadata.GetAllTopics()
		w.WriteCompactArrayLen(len(allTopics))
		for _, t := range allTopics {
			h.encodeTopicV3(w, t.Name, header)
		}
	} else {
		w.WriteCompactArrayLen(len(topics))
		for _, t := range topics {
			h.encodeTopicV3(w, t.name, header)
		}
	}

	w.WriteTaggedFields()
	return w.PrependLength()
}

func (h *DescribeTopicPartitionsHandler) handleV0(r *protocol.Reader, header *types.RequestHeader) []byte {
	type topicReq struct {
		name string
	}
	var topics []topicReq

	numTopics, _ := r.ReadArray(func() error {
		name, err := r.ReadString()
		if err != nil {
			return err
		}
		topics = append(topics, topicReq{name: name})
		return nil
	})

	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrNone))

	if numTopics == 0 {
		allTopics := h.metadata.GetAllTopics()
		w.WriteArrayLen(int32(len(allTopics)))
		for _, t := range allTopics {
			h.encodeTopicLegacy(w, t.Name)
		}
	} else {
		w.WriteArrayLen(int32(len(topics)))
		for _, t := range topics {
			h.encodeTopicLegacy(w, t.name)
		}
	}

	return w.PrependLength()
}

func (h *DescribeTopicPartitionsHandler) encodeTopicV3(w *protocol.Writer, topicName string, header *types.RequestHeader) {
	topic, ok := h.metadata.GetTopic(topicName)

	if !ok {
		log.Printf("unknown topic in describe: %s", topicName)
		w.WriteCompactString(topicName)
		w.WriteInt16(int16(types.ErrUnknownTopicOrPartition))
		w.WriteCompactArrayLen(0)
		w.WriteBool(false)
		w.WriteTaggedFields()
		return
	}

	w.WriteCompactString(topic.Name)
	w.WriteInt16(int16(types.ErrNone))

	partitionCount := len(topic.Partitions)
	w.WriteCompactArrayLen(partitionCount)

	for pid := int32(0); pid < int32(partitionCount); pid++ {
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
}

func (h *DescribeTopicPartitionsHandler) encodeTopicLegacy(w *protocol.Writer, topicName string) {
	topic, ok := h.metadata.GetTopic(topicName)

	if !ok {
		w.WriteString(topicName)
		w.WriteInt16(int16(types.ErrUnknownTopicOrPartition))
		w.WriteArrayLen(0)
		return
	}

	w.WriteString(topic.Name)
	w.WriteInt16(int16(types.ErrNone))

	partitionCount := len(topic.Partitions)
	w.WriteArrayLen(int32(partitionCount))

	for pid := int32(0); pid < int32(partitionCount); pid++ {
		partition, kerr := h.metadata.GetPartition(topic.Name, pid)
		if kerr != types.ErrNone {
			continue
		}

		w.WriteInt32(partition.PartitionID)
		w.WriteInt16(int16(types.ErrNone))
		w.WriteInt32(partition.Leader)
	}
}
