package metadata

import (
	"sync"

	"github.com/build-your-own/kafka-broker/internal/types"
)

type MetadataManager struct {
	mu       sync.RWMutex
	topics   map[string]*TopicMetadata
	nodeID   int32
}

type TopicMetadata struct {
	Name       string
	Partitions map[int32]*PartitionMetadata
}

type PartitionMetadata struct {
	PartitionID int32
	Leader      int32
}

func NewMetadataManager(nodeID int32) *MetadataManager {
	return &MetadataManager{
		topics: make(map[string]*TopicMetadata),
		nodeID: nodeID,
	}
}

func (m *MetadataManager) CreateTopic(name string, numPartitions int32) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.topics[name]; ok {
		return
	}

	topic := &TopicMetadata{
		Name:       name,
		Partitions: make(map[int32]*PartitionMetadata),
	}

	for i := int32(0); i < numPartitions; i++ {
		topic.Partitions[i] = &PartitionMetadata{
			PartitionID: i,
			Leader:      m.nodeID,
		}
	}

	m.topics[name] = topic
}

func (m *MetadataManager) GetTopic(name string) (*TopicMetadata, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.topics[name]
	return t, ok
}

func (m *MetadataManager) GetAllTopics() []*TopicMetadata {
	m.mu.RLock()
	defer m.mu.RUnlock()

	topics := make([]*TopicMetadata, 0, len(m.topics))
	for _, t := range m.topics {
		topics = append(topics, t)
	}
	return topics
}

func (m *MetadataManager) GetPartition(topicName string, partitionID int32) (*PartitionMetadata, types.KError) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	topic, ok := m.topics[topicName]
	if !ok {
		return nil, types.ErrUnknownTopicOrPartition
	}

	partition, ok := topic.Partitions[partitionID]
	if !ok {
		return nil, types.ErrUnknownTopicOrPartition
	}

	return partition, types.ErrNone
}

func (m *MetadataManager) TopicExists(name string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.topics[name]
	return ok
}

func (m *MetadataManager) NodeID() int32 {
	return m.nodeID
}
