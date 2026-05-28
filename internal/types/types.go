package types

const (
	APIKeyProduce              int16 = 0
	APIKeyFetch                int16 = 1
	APIKeyListOffsets          int16 = 2
	APIKeyMetadata             int16 = 3
	APIKeyApiVersions          int16 = 18
	APIKeyDescribeTopicPartitions int16 = 85
)

type RequestHeader struct {
	Length        int32
	APIKey        int16
	APIVersion    int16
	CorrelationID int32
	ClientID      string
}

type ApiVersionEntry struct {
	APIKey     int16
	MinVersion int16
	MaxVersion int16
}

type TopicInfo struct {
	Name       string
	Partitions []int32
}

type PartitionInfo struct {
	Topic     string
	Partition int32
	Leader    int32
}

type Record struct {
	Offset      int64
	Timestamp   int64
	Key         []byte
	Value       []byte
	Headers     []RecordHeader
}

type RecordHeader struct {
	Key   string
	Value []byte
}

type RecordBatch struct {
	BaseOffset           int64
	PartitionLeaderEpoch int32
	Magic                int8
	CRC                  uint32
	Attributes           int16
	LastOffsetDelta      int32
	BaseTimestamp        int64
	MaxTimestamp         int64
	ProducerID           int64
	ProducerEpoch        int16
	BaseSequence         int32
	Records              []Record
}
