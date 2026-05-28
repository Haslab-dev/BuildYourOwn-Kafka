package protocol

import (
	"encoding/binary"
	"errors"
	"io"
)

var ErrIncompleteRead = errors.New("incomplete read")

type Reader struct {
	buf []byte
	off int
}

func NewReader(data []byte) *Reader {
	return &Reader{buf: data, off: 0}
}

func (r *Reader) Remaining() int {
	return len(r.buf) - r.off
}

func (r *Reader) ReadBytes(n int) ([]byte, error) {
	if r.off+n > len(r.buf) {
		return nil, ErrIncompleteRead
	}
	b := make([]byte, n)
	copy(b, r.buf[r.off:r.off+n])
	r.off += n
	return b, nil
}

func (r *Reader) ReadInt8() (int8, error) {
	b, err := r.ReadBytes(1)
	if err != nil {
		return 0, err
	}
	return int8(b[0]), nil
}

func (r *Reader) ReadInt16() (int16, error) {
	b, err := r.ReadBytes(2)
	if err != nil {
		return 0, err
	}
	return int16(binary.BigEndian.Uint16(b)), nil
}

func (r *Reader) ReadInt32() (int32, error) {
	b, err := r.ReadBytes(4)
	if err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(b)), nil
}

func (r *Reader) ReadInt64() (int64, error) {
	b, err := r.ReadBytes(8)
	if err != nil {
		return 0, err
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

func (r *Reader) ReadString() (string, error) {
	length, err := r.ReadInt16()
	if err != nil {
		return "", err
	}
	if length < 0 {
		return "", nil
	}
	b, err := r.ReadBytes(int(length))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (r *Reader) ReadCompactString() (string, error) {
	length, err := r.ReadUvarint()
	if err != nil {
		return "", err
	}
	if length == 0 {
		return "", nil
	}
	b, err := r.ReadBytes(int(length - 1))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (r *Reader) ReadBytesByLength() ([]byte, error) {
	length, err := r.ReadInt32()
	if err != nil {
		return nil, err
	}
	if length < 0 {
		return nil, nil
	}
	return r.ReadBytes(int(length))
}

func (r *Reader) ReadCompactBytes() ([]byte, error) {
	length, err := r.ReadUvarint()
	if err != nil {
		return nil, err
	}
	if length == 0 {
		return nil, nil
	}
	return r.ReadBytes(int(length - 1))
}

func (r *Reader) ReadCompactNullableString() (string, error) {
	length, err := r.ReadUvarint()
	if err != nil {
		return "", err
	}
	if length == 0 {
		return "", nil
	}
	b, err := r.ReadBytes(int(length - 1))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (r *Reader) ReadBool() (bool, error) {
	b, err := r.ReadInt8()
	if err != nil {
		return false, err
	}
	return b != 0, nil
}

func (r *Reader) ReadUvarint() (uint32, error) {
	var x uint32
	var s uint
	for i := 0; i < 5; i++ {
		b, err := r.ReadInt8()
		if err != nil {
			return 0, err
		}
		if b < 0 {
			if i < 4 {
				x |= uint32(b&0x7F) << s
			}
			s += 7
			if s > 31 {
				return 0, errors.New("overflow")
			}
			continue
		}
		x |= uint32(b) << s
		return x, nil
	}
	return x, errors.New("overflow")
}

func (r *Reader) ReadArray(fn func() error) (int32, error) {
	count, err := r.ReadInt32()
	if err != nil {
		return 0, err
	}
	for i := int32(0); i < count; i++ {
		if err := fn(); err != nil {
			return count, err
		}
	}
	return count, nil
}

func (r *Reader) ReadCompactArray(fn func() error) (int, error) {
	count, err := r.ReadUvarint()
	if err != nil {
		return 0, err
	}
	for i := 0; i < int(count)-1; i++ {
		if err := fn(); err != nil {
			return int(count) - 1, err
		}
	}
	return int(count) - 1, nil
}

func ReadFrame(conn io.Reader) ([]byte, error) {
	sizeBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, sizeBuf); err != nil {
		return nil, err
	}
	size := int32(binary.BigEndian.Uint32(sizeBuf))
	if size <= 0 {
		return nil, errors.New("invalid frame size")
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, err
	}
	return payload, nil
}
