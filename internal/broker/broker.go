package broker

import (
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/build-your-own/kafka-broker/internal/api"
	"github.com/build-your-own/kafka-broker/internal/metadata"
	"github.com/build-your-own/kafka-broker/internal/protocol"
	"github.com/build-your-own/kafka-broker/internal/storage"
	"github.com/build-your-own/kafka-broker/internal/types"
)

type pendingResponse struct {
	correlationID int32
	data          []byte
}

type Broker struct {
	port          int
	listener      net.Listener
	shutdown      chan struct{}
	wg            sync.WaitGroup
	connCount     atomic.Int64
	apiVersions   *api.ApiVersionsHandler
	metadata      *metadata.MetadataManager
	storage       *storage.StorageEngine
	describeTopic *api.DescribeTopicPartitionsHandler
	fetch         *api.FetchHandler
	produce       *api.ProduceHandler
}

func NewBroker(port int, dataDir string) *Broker {
	nodeID := int32(1)
	mm := metadata.NewMetadataManager(nodeID)
	se := storage.NewStorageEngine(dataDir)

	b := &Broker{
		port:          port,
		shutdown:      make(chan struct{}),
		apiVersions:   api.NewApiVersionsHandler(),
		metadata:      mm,
		storage:       se,
		describeTopic: api.NewDescribeTopicPartitionsHandler(mm, se),
		fetch:         api.NewFetchHandler(se, mm),
		produce:       api.NewProduceHandler(se, mm),
	}

	mm.CreateTopic("test-topic", 1)
	mm.CreateTopic("multi-partition-topic", 3)
	return b
}

func isCompactHeader(frame []byte) bool {
	if len(frame) < 8 {
		return false
	}
	apiKey := int16(frame[0])<<8 | int16(frame[1])
	apiVersion := int16(frame[2])<<8 | int16(frame[3])

	if apiKey == int16(types.APIKeyApiVersions) && apiVersion < 3 {
		return false
	}

	return true
}

func (b *Broker) Start() error {
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", b.port))
	if err != nil {
		return fmt.Errorf("failed to listen on port %d: %w", b.port, err)
	}
	b.listener = ln

	log.Printf("broker listening on :%d", b.port)

	b.wg.Add(1)
	go b.acceptLoop()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-sigCh:
		log.Println("shutting down...")
	case <-b.shutdown:
		log.Println("shutdown signal received")
	}

	return b.Close()
}

func (b *Broker) acceptLoop() {
	defer b.wg.Done()
	for {
		conn, err := b.listener.Accept()
		if err != nil {
			select {
			case <-b.shutdown:
				return
			default:
				log.Printf("accept error: %v", err)
				continue
			}
		}

		b.connCount.Add(1)
		log.Printf("client connected: %s (active: %d)", conn.RemoteAddr(), b.connCount.Load())
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			defer b.connCount.Add(-1)
			b.handleConnection(conn)
		}()
	}
}

func (b *Broker) handleConnection(conn net.Conn) {
	defer func() {
		conn.Close()
		log.Printf("client disconnected: %s (active: %d)", conn.RemoteAddr(), b.connCount.Load())
	}()

	writeMu := sync.Mutex{}
	sem := make(chan struct{}, 8)

	for {
		frame, frameErr := protocol.ReadFrame(conn)
		if frameErr != nil {
			return
		}

		reader := protocol.NewReader(frame)

		var header *types.RequestHeader
		var headerErr error

		if isCompactHeader(frame) {
			header, headerErr = protocol.ParseRequestHeaderCompact(reader)
		} else {
			header, headerErr = protocol.ParseRequestHeader(reader)
		}

		if headerErr != nil {
			log.Printf("failed to parse request header: %v", headerErr)
			return
		}

		log.Printf("request: api=%d version=%d correlation=%d client=%s",
			header.APIKey, header.APIVersion, header.CorrelationID, header.ClientID)

		sem <- struct{}{}
		go func(hdr *types.RequestHeader, rd *protocol.Reader) {
			defer func() { <-sem }()
			response := b.dispatch(hdr, rd)
			if response == nil {
				return
			}
			writeMu.Lock()
			defer writeMu.Unlock()
			if _, err := conn.Write(response); err != nil {
				log.Printf("write error: %v", err)
			}
		}(header, reader)
	}
}

func (b *Broker) dispatch(header *types.RequestHeader, reader *protocol.Reader) []byte {
	switch header.APIKey {
	case types.APIKeyApiVersions:
		return b.apiVersions.Handle(reader, header)
	case types.APIKeyDescribeTopicPartitions:
		return b.describeTopic.Handle(reader, header)
	case types.APIKeyFetch:
		return b.fetch.Handle(reader, header)
	case types.APIKeyProduce:
		return b.produce.Handle(reader, header)
	default:
		log.Printf("unsupported API key: %d", header.APIKey)
		return b.sendUnsupportedAPI(header)
	}
}

func (b *Broker) sendUnsupportedAPI(header *types.RequestHeader) []byte {
	w := protocol.NewWriter()
	w.WriteInt32(header.CorrelationID)
	w.WriteInt16(int16(types.ErrUnsupportedVersion))
	return w.PrependLength()
}

func (b *Broker) Close() error {
	close(b.shutdown)
	if b.listener != nil {
		b.listener.Close()
	}
	b.wg.Wait()
	return nil
}
