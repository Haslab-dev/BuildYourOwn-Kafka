package api

import (
	"github.com/build-your-own/kafka-broker/internal/protocol"
	"github.com/build-your-own/kafka-broker/internal/types"
)

type ApiVersionsHandler struct {
	supportedVersions []types.ApiVersionEntry
}

func NewApiVersionsHandler() *ApiVersionsHandler {
	return &ApiVersionsHandler{
		supportedVersions: []types.ApiVersionEntry{
			{APIKey: types.APIKeyProduce, MinVersion: 0, MaxVersion: 9},
			{APIKey: types.APIKeyFetch, MinVersion: 0, MaxVersion: 13},
			{APIKey: types.APIKeyListOffsets, MinVersion: 0, MaxVersion: 7},
			{APIKey: types.APIKeyMetadata, MinVersion: 0, MaxVersion: 12},
			{APIKey: types.APIKeyApiVersions, MinVersion: 0, MaxVersion: 4},
			{APIKey: types.APIKeyDescribeTopicPartitions, MinVersion: 0, MaxVersion: 4},
		},
	}
}

func (h *ApiVersionsHandler) Handle(r *protocol.Reader, header *types.RequestHeader) []byte {
	switch {
	case header.APIVersion >= 3:
		return h.handleV3(header)
	default:
		return h.handleLegacy(header)
	}
}

func (h *ApiVersionsHandler) handleV3(header *types.RequestHeader) []byte {
	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrNone))
	w.WriteCompactArrayLen(len(h.supportedVersions))

	for _, v := range h.supportedVersions {
		w.WriteInt16(v.APIKey)
		w.WriteInt16(v.MinVersion)
		w.WriteInt16(v.MaxVersion)
		w.WriteTaggedFields()
	}

	w.WriteTaggedFields()
	return w.PrependLength()
}

func (h *ApiVersionsHandler) handleLegacy(header *types.RequestHeader) []byte {
	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrNone))
	w.WriteArrayLen(int32(len(h.supportedVersions)))

	for _, v := range h.supportedVersions {
		w.WriteInt16(v.APIKey)
		w.WriteInt16(v.MinVersion)
		w.WriteInt16(v.MaxVersion)
	}

	return w.PrependLength()
}
