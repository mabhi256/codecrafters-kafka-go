package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
)

type ProduceRequest struct {
	TransactionalID *string // COMPACT_NULLABLE_STRING
	ACKs            int16
	TimeoutMS       int32
	Topics          []ProduceTopicReq
	Tags            []Tag
}

func (pr *ProduceRequest) String() string {
	jsonData, _ := json.MarshalIndent(pr, "", "  ")
	return string(jsonData)
}

func parseProduceRequest(buf *bytes.Buffer) *ProduceRequest {
	var request ProduceRequest

	request.TransactionalID = parseCompactNullableString(buf)
	binary.Read(buf, binary.BigEndian, &request.ACKs)
	binary.Read(buf, binary.BigEndian, &request.TimeoutMS)

	topicsCount, _ := binary.ReadUvarint(buf)
	for range topicsCount - 1 {
		topic := parseProduceTopicReq(buf)
		request.Topics = append(request.Topics, *topic)
	}

	request.Tags = parseTagArray(buf)

	return &request
}

type ProduceTopicReq struct {
	Name       string // COMPACT_STRING
	Partitions []ProducePartitionReq
	Tags       []Tag
}

func parseProduceTopicReq(buf *bytes.Buffer) *ProduceTopicReq {
	var topic ProduceTopicReq

	topic.Name = parseCompactString(buf)

	partitionCount, _ := binary.ReadUvarint(buf)
	for range partitionCount - 1 {
		partition := parseProducePartitionReq(buf)
		topic.Partitions = append(topic.Partitions, *partition)
	}

	topic.Tags = parseTagArray(buf)

	return &topic
}

type ProducePartitionReq struct {
	PartitionID  int32
	Records      []RecordBatch // COMPACT_RECORDS
	RecordsBytes []byte
	Tags         []Tag
}

func parseProducePartitionReq(buf *bytes.Buffer) *ProducePartitionReq {
	var partition ProducePartitionReq

	binary.Read(buf, binary.BigEndian, &partition.PartitionID)

	recordsSize, _ := binary.ReadUvarint(buf)
	if recordsSize-1 > 0 {
		partition.RecordsBytes = make([]byte, recordsSize-1)
		buf.Read(partition.RecordsBytes)

		// fmt.Println(hex.Dump(partition.RecordsBytes))
		newBuffer := bytes.NewBuffer(partition.RecordsBytes)
		partition.Records = parseRecordBatchArray(newBuffer, false)
	}

	partition.Tags = parseTagArray(buf)

	return &partition
}

// ------

type ProduceResponse struct {
	Topics         []*ProduceTopicResponse
	ThrottleTimeMS int32
	Tags           []Tag
}

func (pr *ProduceResponse) encode(buf *bytes.Buffer) {
	encodeCompactArray(buf, pr.Topics)
	binary.Write(buf, binary.BigEndian, pr.ThrottleTimeMS)
	encodeTags(buf, pr.Tags)
}

type ProduceTopicResponse struct {
	Name       string // COMPACT_STRING
	Partitions []*ProducePartitionResponse
	Tags       []Tag
}

func (ptr *ProduceTopicResponse) encode(buf *bytes.Buffer) {
	encodeCompactString(buf, ptr.Name)
	encodeCompactArray(buf, ptr.Partitions)
	encodeTags(buf, ptr.Tags)
}

type ProducePartitionResponse struct {
	PartitionID     int32
	ErrorCode       ErrorCode
	BaseOffset      int64
	LogAppendTimeMS int64
	LogStartOffset  int64
	RecordErrors    []*ProduceRecordError
	ErrorMessage    *string // COMPACT_NULLABLE_STRING
	Tags            []Tag
}

func (ppr *ProducePartitionResponse) encode(buf *bytes.Buffer) {
	binary.Write(buf, binary.BigEndian, ppr.PartitionID)
	binary.Write(buf, binary.BigEndian, ppr.ErrorCode)
	binary.Write(buf, binary.BigEndian, ppr.BaseOffset)
	binary.Write(buf, binary.BigEndian, ppr.LogAppendTimeMS)
	binary.Write(buf, binary.BigEndian, ppr.LogStartOffset)

	encodeCompactArray(buf, ppr.RecordErrors)
	encodeCompactNullableString(buf, ppr.ErrorMessage)

	encodeTags(buf, ppr.Tags)
}

type ProduceRecordError struct {
	BatchID      int32
	ErrorMessage *string // COMPACT_NULLABLE_STRING
	Tags         []Tag
}

func (pre *ProduceRecordError) encode(buf *bytes.Buffer) {
	binary.Write(buf, binary.BigEndian, pre.BatchID)
	encodeCompactNullableString(buf, pre.ErrorMessage)
	encodeTags(buf, pre.Tags)
}

func createProduceResponse(correlationId int32, req *ProduceRequest) *bytes.Buffer {
	buf := new(bytes.Buffer)

	//------ Header ------
	header := ResponseHeaderV1{CorrelationId: correlationId}
	header.encode(buf)

	//------ Body ------
	body := ProduceResponse{ThrottleTimeMS: 0}

	for _, tr := range req.Topics {
		topicRes := ProduceTopicResponse{Name: tr.Name}

		for _, pr := range tr.Partitions {
			partitionRes := ProducePartitionResponse{
				PartitionID:     pr.PartitionID,
				BaseOffset:      -1,
				LogAppendTimeMS: -1,
				LogStartOffset:  -1,
			}
			topicID, topicExists := TopicNameMap[tr.Name]

			// var partitionRecord PartitionRecord
			var partitionExists bool
			if !topicExists {
				fmt.Println("----- Topic Doesn't Exist -----")
				partitionRes.ErrorCode = UNKNOWN_TOPIC_OR_PARTITION
			} else {
				_, partitionExists = PartitionMap[topicID][pr.PartitionID]
				if !partitionExists {
					fmt.Println("----- Partition Doesn't Exist -----")
					partitionRes.ErrorCode = UNKNOWN_TOPIC_OR_PARTITION
				} else {
					partitionRes.BaseOffset = 0
					partitionRes.LogStartOffset = 0

					// Write to partition log
					filePath := fmt.Sprintf("%s/%s-%d/%s", LOG_DIR, tr.Name, pr.PartitionID, LOG_FILEPATH)
					file, err := os.OpenFile(filePath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0666)
					if err != nil {
						panic(err.Error())
					}
					defer file.Close()

					file.Write(pr.RecordsBytes)
				}
			}
			// partitionRes.Tags = nil
			topicRes.Partitions = append(topicRes.Partitions, &partitionRes)
		}
		// topicRes.Tags = nil
		body.Topics = append(body.Topics, &topicRes)
	}

	// body.Tags = nil
	body.encode(buf)

	return buf
}
