package main

import (
	"encoding/binary"

	"github.com/google/uuid"
)

type Parser struct {
	data []byte
	pos  int
}

func NewParser(req []byte) *Parser {
	return &Parser{
		data: req,
		pos:  0,
	}
}

func (p *Parser) consumeByte() int8 {
	if p.pos+1 > len(p.data) {
		panic("Trying to read data beyond EOF")
	}

	value := p.data[p.pos]
	p.pos += 1
	return int8(value)
}

func (p *Parser) consume2Bytes() int16 {
	if p.pos+2 > len(p.data) {
		panic("Trying to read data beyond EOF")
	}

	value := binary.BigEndian.Uint16(p.data[p.pos:])
	p.pos += 2
	return int16(value)
}

func (p *Parser) consume4Bytes() int32 {
	if p.pos+4 > len(p.data) {
		panic("Trying to read data beyond EOF")
	}

	value := binary.BigEndian.Uint32(p.data[p.pos:])
	p.pos += 4
	return int32(value)
}

func (p *Parser) consume8Bytes() int64 {
	if p.pos+8 > len(p.data) {
		panic("Trying to read data beyond EOF")
	}

	value := binary.BigEndian.Uint64(p.data[p.pos:])
	p.pos += 8
	return int64(value)
}

func (p *Parser) consumeUUID() [16]byte {
	if p.pos+16 > len(p.data) {
		panic("Trying to read metadata beyond EOF")
	}

	value := uuid.UUID(p.data[p.pos : p.pos+16])
	p.pos += 16
	return value
}

// 1000_0010 0000_0001 		// Original inputs.
//  000_0010  000_0001		// Drop continuation bits.
//  000_0001  000_0010		// Convert to big-endian.
//      00000010000010		// Concatenate.
//       128 + 2 = 130 		// Interpret as an unsigned 64-bit integer.

const VARINT_CONTINUATION_MASK = 0x80 // 0b1000_0000
const VARINT_VALUE_MASK = 0x7F        // 0b0111_1111

// Little-Endian varint
func (p *Parser) consumeUnsignedVarint() uint32 {
	var num uint32

	for p.pos < len(p.data) {
		curr := uint32(p.consumeByte())

		value := curr & VARINT_VALUE_MASK

		if num == 0 {
			num = value
		} else {
			num = value<<7 | num
		}

		if (curr & VARINT_CONTINUATION_MASK) == 0 {
			return num
		}
	}
	panic("Invalid varint: Trying to read data beyond EOF")
}

// zig-zag encoding for signed varint
// positive integer p is encoded as even, 2 * p
// negative integer n is encoded as odd, 2 * |n| - 1
func (p *Parser) consumeSignedVarInt() int64 {
	num := int64(p.consumeUnsignedVarint())

	if num%2 == 0 {
		return num / 2
	}

	return -(num + 1) / 2
}

func (p *Parser) parseString(n int) string {
	if p.pos+n > len(p.data) {
		panic("Trying to read metadata beyond EOF")
	}

	value := string(p.data[p.pos : p.pos+n])
	p.pos += n
	return value
}

func (p *Parser) consumeString() string {
	n := int(p.consume2Bytes())
	return p.parseString(n)
}

func (p *Parser) consumeNullableString() *string {
	n := int(p.consume2Bytes())

	if n > 0 {
		value := p.parseString(n)
		return &value
	}
	return nil
}

func (p *Parser) consumeCompactString() string {
	n := int(p.consumeUnsignedVarint()) - 1
	return p.parseString(n)
}

func (p *Parser) consumeCompactNullableString() *string {
	n := int(p.consumeUnsignedVarint()) - 1

	if n > 0 {
		value := p.parseString(n)
		return &value
	}
	return nil
}

type Tag struct {
	TagID   uint32
	TagData []byte
}

func (p *Parser) consumeTags() []Tag {
	var tags []Tag

	numTags := p.consumeUnsignedVarint()
	for range numTags {
		tagId := p.consumeUnsignedVarint()
		tagLength := p.consumeUnsignedVarint()
		tagData := p.data[p.pos : p.pos+int(tagLength)]

		tags = append(tags, Tag{TagID: tagId, TagData: tagData})
		p.pos += int(tagLength)
	}

	return tags
}

func filterRecordBatchesByOffset(logData []byte, fetchOffset int64) []byte {
	if len(logData) == 0 {
		return logData
	}

	result := []byte{}
	pos := 0

	for pos < len(logData) {
		if pos+12 > len(logData) {
			break
		}

		// Read BaseOffset (first 8 bytes of RecordBatch)
		baseOffset := int64(binary.BigEndian.Uint64(logData[pos : pos+8]))

		// Read BatchLength (next 4 bytes)
		batchLength := int32(binary.BigEndian.Uint32(logData[pos+8 : pos+12]))

		// Total size: 8 (baseOffset) + 4 (batchLength) + batchLength
		totalSize := 12 + int(batchLength)

		// Include this batch only if baseOffset >= fetchOffset
		if baseOffset >= fetchOffset {
			result = append(result, logData[pos:pos+totalSize]...)
		}

		pos += totalSize
	}

	return result
}
