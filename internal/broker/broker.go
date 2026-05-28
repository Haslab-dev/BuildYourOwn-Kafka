package broker

import (
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
)

type Broker struct {
	port     int
	listener net.Listener
	shutdown chan struct{}
}

func NewBroker(port int) *Broker {
	return &Broker{
		port:     port,
		shutdown: make(chan struct{}),
	}
}

func (b *Broker) Start() error {
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", b.port))
	if err != nil {
		return fmt.Errorf("failed to listen on port %d: %w", b.port, err)
	}
	b.listener = ln

	log.Printf("broker listening on :%d", b.port)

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

		log.Printf("client connected: %s", conn.RemoteAddr())
		go b.handleConnection(conn)
	}
}

func (b *Broker) handleConnection(conn net.Conn) {
	defer func() {
		conn.Close()
		log.Printf("client disconnected: %s", conn.RemoteAddr())
	}()

	buf := make([]byte, 4096)
	for {
		_, err := conn.Read(buf)
		if err != nil {
			return
		}
	}
}

func (b *Broker) Close() error {
	close(b.shutdown)
	if b.listener != nil {
		return b.listener.Close()
	}
	return nil
}
