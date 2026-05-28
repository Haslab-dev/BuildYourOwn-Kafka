package storage

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/build-your-own/kafka-broker/internal/types"
)

type LogSegment struct {
	mu       sync.Mutex
	file     *os.File
	filePath string
	baseOffset  int64
	nextOffset  int64
}

type PartitionLog struct {
	mu       sync.Mutex
	topic    string
	partition int32
	segment  *LogSegment
	baseDir  string
}

type StorageEngine struct {
	mu        sync.RWMutex
	logs      map[string]*PartitionLog
	baseDir   string
}

func NewStorageEngine(baseDir string) *StorageEngine {
	return &StorageEngine{
		logs:    make(map[string]*PartitionLog),
		baseDir: baseDir,
	}
}

func (s *StorageEngine) GetOrCreateLog(topic string, partition int32) (*PartitionLog, error) {
	key := fmt.Sprintf("%s-%d", topic, partition)
	s.mu.Lock()
	defer s.mu.Unlock()

	if log, ok := s.logs[key]; ok {
		return log, nil
	}

	dir := filepath.Join(s.baseDir, topic)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	log := &PartitionLog{
		topic:     topic,
		partition: partition,
		baseDir:   dir,
	}

	segment, err := log.openSegment()
	if err != nil {
		return nil, err
	}
	log.segment = segment
	s.logs[key] = log
	return log, nil
}

func (p *PartitionLog) openSegment() (*LogSegment, error) {
	filePath := filepath.Join(p.baseDir, fmt.Sprintf("%d.log", p.partition))

	var baseOff int64
	if info, err := os.Stat(filePath); err == nil && info.Size() > 0 {
		baseOff = p.recoverBaseOffset(filePath)
	}

	f, err := os.OpenFile(filePath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	seg := &LogSegment{
		file:      f,
		filePath:  filePath,
		baseOffset: baseOff,
		nextOffset: baseOff,
	}

	if baseOff > 0 {
		seg.nextOffset = p.recoverNextOffset(f, baseOff)
	}

	return seg, nil
}

func (p *PartitionLog) recoverBaseOffset(filePath string) int64 {
	f, err := os.Open(filePath)
	if err != nil {
		return 0
	}
	defer f.Close()

	var buf [8]byte
	n, err := f.Read(buf[:])
	if n < 8 || err != nil {
		return 0
	}
	return int64(binary.BigEndian.Uint64(buf[:]))
}

func (p *PartitionLog) recoverNextOffset(f *os.File, baseOff int64) int64 {
	offset := baseOff
	for {
		var sizeBuf [4]byte
		_, err := f.Read(sizeBuf[:])
		if err != nil {
			break
		}
		recordSize := int32(binary.BigEndian.Uint32(sizeBuf[:]))
		if recordSize <= 0 {
			break
		}
		buf := make([]byte, recordSize)
		_, err = f.Read(buf)
		if err != nil {
			break
		}
		offset++
	}
	return offset
}

func (p *PartitionLog) Append(record *types.Record) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	offset := p.segment.nextOffset
	record.Offset = offset

	data := encodeRecord(record)

	p.segment.mu.Lock()
	defer p.segment.mu.Unlock()

	sizeBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(sizeBuf, uint32(len(data)))
	if _, err := p.segment.file.Write(sizeBuf); err != nil {
		return -1, err
	}
	if _, err := p.segment.file.Write(data); err != nil {
		return -1, err
	}
	if err := p.segment.file.Sync(); err != nil {
		return -1, err
	}

	p.segment.nextOffset = offset + 1
	return offset, nil
}

func (p *PartitionLog) Read(offset int64, maxBytes int32) ([]types.Record, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.segment.mu.Lock()
	defer p.segment.mu.Unlock()

	if offset < p.segment.baseOffset {
		offset = p.segment.baseOffset
	}

	if _, err := p.segment.file.Seek(0, 0); err != nil {
		return nil, err
	}

	records := make([]types.Record, 0)
	currentOffset := p.segment.baseOffset
	totalBytes := int32(0)

	for currentOffset < p.segment.nextOffset {
		var sizeBuf [4]byte
		_, err := p.segment.file.Read(sizeBuf[:])
		if err != nil {
			break
		}
		recordSize := int32(binary.BigEndian.Uint32(sizeBuf[:]))
		if recordSize <= 0 {
			break
		}

		data := make([]byte, recordSize)
		_, err = p.segment.file.Read(data)
		if err != nil {
			break
		}

		if currentOffset >= offset {
			record := decodeRecord(data)
			record.Offset = currentOffset
			records = append(records, *record)
			totalBytes += recordSize + 4
			if totalBytes >= maxBytes {
				break
			}
		}
		currentOffset++
	}

	return records, nil
}

func (p *PartitionLog) NextOffset() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.segment.nextOffset
}

func encodeRecord(r *types.Record) []byte {
	w := NewWriter()
	w.WriteInt64(r.Timestamp)
	w.WriteInt32(int32(len(r.Key)))
	if len(r.Key) > 0 {
		w.WriteRaw(r.Key)
	}
	w.WriteInt32(int32(len(r.Value)))
	if len(r.Value) > 0 {
		w.WriteRaw(r.Value)
	}
	return w.Bytes()
}

func decodeRecord(data []byte) *types.Record {
	r := NewReader(data)
	ts, _ := r.ReadInt64()
	keyLen, _ := r.ReadInt32()
	var key []byte
	if keyLen > 0 {
		key, _ = r.ReadBytes(int(keyLen))
	}
	valLen, _ := r.ReadInt32()
	var val []byte
	if valLen > 0 {
		val, _ = r.ReadBytes(int(valLen))
	}
	return &types.Record{
		Timestamp: ts,
		Key:       key,
		Value:     val,
	}
}

func NewWriter() *RecordWriter {
	return &RecordWriter{buf: make([]byte, 0, 256)}
}

type RecordWriter struct {
	buf []byte
}

func (w *RecordWriter) Bytes() []byte { return w.buf }

func (w *RecordWriter) WriteInt64(v int64) {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	w.buf = append(w.buf, b...)
}

func (w *RecordWriter) WriteInt32(v int32) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(v))
	w.buf = append(w.buf, b...)
}

func (w *RecordWriter) WriteBytes(b []byte) {
	w.buf = append(w.buf, b...)
}

func (w *RecordWriter) WriteRaw(b []byte) {
	w.buf = append(w.buf, b...)
}

func NewReader(data []byte) *RecordReader {
	return &RecordReader{buf: data, off: 0}
}

type RecordReader struct {
	buf []byte
	off int
}

func (r *RecordReader) ReadInt64() (int64, error) {
	if r.off+8 > len(r.buf) {
		return 0, fmt.Errorf("eof")
	}
	v := int64(binary.BigEndian.Uint64(r.buf[r.off:]))
	r.off += 8
	return v, nil
}

func (r *RecordReader) ReadInt32() (int32, error) {
	if r.off+4 > len(r.buf) {
		return 0, fmt.Errorf("eof")
	}
	v := int32(binary.BigEndian.Uint32(r.buf[r.off:]))
	r.off += 4
	return v, nil
}

func (r *RecordReader) ReadBytes(n int) ([]byte, error) {
	if r.off+n > len(r.buf) {
		return nil, fmt.Errorf("eof")
	}
	b := make([]byte, n)
	copy(b, r.buf[r.off:r.off+n])
	r.off += n
	return b, nil
}
