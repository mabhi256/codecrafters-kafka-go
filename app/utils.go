package main

import (
	"bytes"
	"encoding/binary"
	"io"

	"github.com/google/uuid"
)

func parseString(buf *bytes.Buffer) string {
	var size int16
	binary.Read(buf, binary.BigEndian, &size)

	value := make([]byte, size)
	io.ReadFull(buf, value)

	return string(value)
}

func parseCompactNullableString(buf *bytes.Buffer) *string {
	var str string
	n, err := binary.ReadUvarint(buf)
	if err != nil {
		panic(err.Error())
	}
	if n == 0 {
		return nil
	}
	if n == 1 {
		return &str
	}
	if n > 32768 { // Kafka's 32KB limit for compact strings
		panic("compact string exceeds 32KB limit")
	}

	strBytes := make([]byte, n-1)
	_, err = io.ReadFull(buf, strBytes)
	if err != nil {
		panic(err.Error())
	}

	str = string(strBytes)
	return &str
}

func parseCompactString(buf *bytes.Buffer) string {
	value := parseCompactNullableString(buf)
	if value == nil {
		panic("Unexpected null in non-nullable compact string")
	}

	return *value
}

func parseUUID(buf *bytes.Buffer) uuid.UUID {
	value := make([]byte, 16)
	io.ReadFull(buf, value)

	return uuid.UUID(value)
}

// -------

func encodeUvarint(buf *bytes.Buffer, value uint64) {
	tmp := make([]byte, binary.MaxVarintLen64)
	n := binary.PutUvarint(tmp, value)
	buf.Write(tmp[:n])
}

type Encoder interface {
	encode(buf *bytes.Buffer)
}

func encodeCompactArray[T Encoder](buf *bytes.Buffer, value []T) {
	encodeUvarint(buf, uint64(len(value)+1)) // compact array
	for _, item := range value {
		item.encode(buf)
	}
}

func encodeCompactInt32Array(buf *bytes.Buffer, value []int32) {
	encodeUvarint(buf, uint64(len(value)+1))
	for _, item := range value {
		binary.Write(buf, binary.BigEndian, item)
	}
}

func encodeCompactString(buf *bytes.Buffer, value string) {
	encodeUvarint(buf, uint64(len(value)+1))
	buf.WriteString(value)
}

func encodeCompactNullableString(buf *bytes.Buffer, value *string) {
	if value == nil {
		buf.WriteByte(0x00)
		return
	}

	encodeCompactString(buf, *value)
}

func encodeCompactBytes(buf *bytes.Buffer, value []byte) {
	encodeUvarint(buf, uint64(len(value)+1))
	buf.Write(value)
}

func encodeCompactNullableBytes(buf *bytes.Buffer, value []byte) {
	if value == nil {
		buf.WriteByte(0x00)
		return
	}

	encodeCompactBytes(buf, value)
}
