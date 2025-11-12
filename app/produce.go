package main

import "encoding/json"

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

type ProduceTopicReq struct {
	Name       string // COMPACT_STRING
	Partitions []ProducePartitionReq
	Tags       []Tag
}

type ProducePartitionReq struct {
	IDX     int32
	Records []byte // COMPACT_RECORDS
	Tags    []Tag
}
