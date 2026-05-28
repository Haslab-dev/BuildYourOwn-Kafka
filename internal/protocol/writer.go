package protocol

import (
	"encoding/binary"
)

type Writer struct {
	buf []byte
}

func NewWriter() *Writer {
	return &Writer{buf: make([]byte, 0, 1024)}
}

func (w *Writer) Bytes() []byte {
	return w.buf
}

func (w *Writer) Len() int {
	return len(w.buf)
}

func (w *Writer) AppendRaw(b []byte) {
	w.buf = append(w.buf, b...)
}

func (w *Writer) WriteInt8(v int8) {
	w.buf = append(w.buf, byte(v))
}

func (w *Writer) WriteInt16(v int16) {
	b := make([]byte, 2)
	binary.BigEndian.PutUint16(b, uint16(v))
	w.buf = append(w.buf, b...)
}

func (w *Writer) WriteInt32(v int32) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(v))
	w.buf = append(w.buf, b...)
}

func (w *Writer) WriteUint32(v uint32) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, v)
	w.buf = append(w.buf, b...)
}

func (w *Writer) WriteInt64(v int64) {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	w.buf = append(w.buf, b...)
}

func (w *Writer) WriteString(s string) {
	w.WriteInt16(int16(len(s)))
	w.buf = append(w.buf, []byte(s)...)
}

func (w *Writer) WriteNullableString(s string) {
	if s == "" {
		w.WriteInt16(-1)
		return
	}
	w.WriteString(s)
}

func (w *Writer) WriteCompactString(s string) {
	length := len(s)
	w.WriteUvarint(uint32(length + 1))
	w.buf = append(w.buf, []byte(s)...)
}

func (w *Writer) WriteCompactNullableString(s string) {
	if s == "" {
		w.WriteUvarint(0)
		return
	}
	w.WriteCompactString(s)
}

func (w *Writer) WriteBytes(b []byte) {
	w.WriteInt32(int32(len(b)))
	w.buf = append(w.buf, b...)
}

func (w *Writer) WriteCompactBytes(b []byte) {
	w.WriteUvarint(uint32(len(b) + 1))
	w.buf = append(w.buf, b...)
}

func (w *Writer) WriteBool(v bool) {
	if v {
		w.WriteInt8(1)
	} else {
		w.WriteInt8(0)
	}
}

func (w *Writer) WriteUvarint(v uint32) {
	for v >= 0x80 {
		w.buf = append(w.buf, byte(v)|0x80)
		v >>= 7
	}
	w.buf = append(w.buf, byte(v))
}

func (w *Writer) WriteTaggedFields() {
	w.WriteUvarint(0)
}

func (w *Writer) PrependLength() []byte {
	length := int32(len(w.buf))
	sizeBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(sizeBuf, uint32(length))
	return append(sizeBuf, w.buf...)
}

func (w *Writer) WriteArrayLen(count int32) {
	w.WriteInt32(count)
}

func (w *Writer) WriteCompactArrayLen(count int) {
	w.WriteUvarint(uint32(count + 1))
}

func (w *Writer) WriteEmptyCompactArray() {
	w.WriteUvarint(1)
}
