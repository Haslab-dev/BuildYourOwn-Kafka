package protocol

import "github.com/build-your-own/kafka-broker/internal/types"

func ParseRequestHeader(r *Reader) (*types.RequestHeader, error) {
	apiKey, err := r.ReadInt16()
	if err != nil {
		return nil, err
	}
	apiVersion, err := r.ReadInt16()
	if err != nil {
		return nil, err
	}
	correlationID, err := r.ReadInt32()
	if err != nil {
		return nil, err
	}

	var clientID string
	if apiVersion >= 0 || apiKey != int16(types.APIKeyApiVersions) {
		clientID, err = r.ReadString()
		if err != nil {
			clientID = ""
		}
	}

	return &types.RequestHeader{
		APIKey:        apiKey,
		APIVersion:    apiVersion,
		CorrelationID: correlationID,
		ClientID:      clientID,
	}, nil
}

func ParseRequestHeaderCompact(r *Reader) (*types.RequestHeader, error) {
	apiKey, err := r.ReadInt16()
	if err != nil {
		return nil, err
	}
	apiVersion, err := r.ReadInt16()
	if err != nil {
		return nil, err
	}
	correlationID, err := r.ReadInt32()
	if err != nil {
		return nil, err
	}
	clientID, err := r.ReadCompactString()
	if err != nil {
		clientID = ""
	}
	_, _ = r.ReadUvarint()

	return &types.RequestHeader{
		APIKey:        apiKey,
		APIVersion:    apiVersion,
		CorrelationID: correlationID,
		ClientID:      clientID,
	}, nil
}
