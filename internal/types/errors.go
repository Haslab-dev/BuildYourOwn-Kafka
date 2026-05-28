package types

type KError int16

const (
	ErrNone                         KError = 0
	ErrUnknownServerError           KError = -1
	ErrOffsetOutOfRange             KError = 1
	ErrCorruptMessage               KError = 2
	ErrUnknownTopicOrPartition      KError = 3
	ErrInvalidFetchSize             KError = 4
	ErrLeaderNotAvailable           KError = 5
	ErrNotLeaderOrFollower          KError = 6
	ErrRequestTimedOut              KError = 7
	ErrBrokerNotAvailable           KError = 8
	ErrReplicaNotAvailable          KError = 9
	ErrMessageTooLarge              KError = 10
	ErrUnsupportedVersion           KError = 35
	ErrTopicAlreadyExists           KError = 36
	ErrInvalidRequest               KError = 42
	ErrUnsupportedForMessageFormat  KError = 43
)

func (e KError) Error() string {
	switch e {
	case ErrNone:
		return "none"
	case ErrUnknownServerError:
		return "unknown server error"
	case ErrOffsetOutOfRange:
		return "offset out of range"
	case ErrCorruptMessage:
		return "corrupt message"
	case ErrUnknownTopicOrPartition:
		return "unknown topic or partition"
	case ErrInvalidFetchSize:
		return "invalid fetch size"
	case ErrLeaderNotAvailable:
		return "leader not available"
	case ErrNotLeaderOrFollower:
		return "not leader or follower"
	case ErrRequestTimedOut:
		return "request timed out"
	case ErrBrokerNotAvailable:
		return "broker not available"
	case ErrReplicaNotAvailable:
		return "replica not available"
	case ErrMessageTooLarge:
		return "message too large"
	case ErrUnsupportedVersion:
		return "unsupported version"
	case ErrTopicAlreadyExists:
		return "topic already exists"
	case ErrInvalidRequest:
		return "invalid request"
	case ErrUnsupportedForMessageFormat:
		return "unsupported for message format"
	default:
		return "unknown error"
	}
}
