package main

import (
	"encoding/json"

	"github.com/google/uuid"
)

type ApiKey int16

const (
	API_VERSIONS_KEY              ApiKey = 18
	DESCRIBE_TOPIC_PARTITIONS_KEY ApiKey = 75
	FETCH_KEY                     ApiKey = 1
)

type RequestHeader struct {
	apiKey        ApiKey
	apiVersion    int16
	correlationID int32
	clientID      string // nullable string, length n in header
	// tag buffer
}

func (p *Parser) ParseRequestHeader() *RequestHeader {
	apiKey := ApiKey(p.consume2Bytes())
	apiVersion := p.consume2Bytes()
	correlationID := p.consume4Bytes()
	clientID := p.consumeString()
	_ = p.consumeTags() // tag buffer

	return &RequestHeader{
		apiKey:        apiKey,
		apiVersion:    apiVersion,
		correlationID: correlationID,
		clientID:      clientID,
	}
}

// ----- ApiVersions -----

type ApiVersionsRequest struct {
	ClientID      string // compact string
	ClientVersion string // compact string
	// tag buffer
}

func (p *Parser) ParseApiVersionsRequest() *ApiVersionsRequest {
	clientID := p.consumeCompactString()
	clientVersion := p.consumeCompactString()
	_ = p.consumeTags()

	return &ApiVersionsRequest{
		ClientID:      clientID,
		ClientVersion: clientVersion,
	}
}

// ----- DescribeTopicPartitions -----

type DescribeTopicPartitionsRequest struct {
	Topics             []string
	RespPartitionLimit int32
	Cursor             int8
	// tag buffer
}

func (p *Parser) ParseTopicsArray() []string {
	var topics []string
	length := p.consumeUnsignedVarint() - 1
	for range length {
		topic := p.consumeCompactString()
		_ = p.consumeTags()

		topics = append(topics, topic)
	}
	return topics
}

func (p *Parser) ParseDescribeTopicPartitionsRequest() *DescribeTopicPartitionsRequest {
	topics := p.ParseTopicsArray()
	respPartitionLimit := p.consume4Bytes()
	cursor := p.consumeByte()
	_ = p.consumeTags()

	return &DescribeTopicPartitionsRequest{
		Topics:             topics,
		RespPartitionLimit: respPartitionLimit,
		Cursor:             cursor,
	}
}

// ----- Fetch -----

type FetchRequest struct {
	MaxWaitMS       int32
	MinBytes        int32
	MaxBytes        int32
	IsolationLevel  int8
	SessionID       int32
	SessionEpoch    int32
	Topics          []FetchTopicReq
	ForgottenTopics []FetchForgotTopicReq
	RackID          string
	// tag buffer
}

func (fr *FetchRequest) String() string {
	jsonData, _ := json.MarshalIndent(fr, "", "  ")
	return string(jsonData)
}

type FetchTopicReq struct {
	TopicID    uuid.UUID
	Partitions []FetchPartitionReq
	// tag buffer
}

type FetchForgotTopicReq struct {
	TopicID    uuid.UUID
	Partitions []int32
	// tag buffer
}

type FetchPartitionReq struct {
	PartitionIndex     int32
	CurrentLeaderEpoch int32
	FetchOffset        int64
	LastFetchedEpoch   int32
	LogStartOffset     int64
	PartitionMaxBytes  int32
	// tag buffer
}

func (p *Parser) ParseFetchRequest() *FetchRequest {
	maxWaitMS := p.consume4Bytes()
	minBytes := p.consume4Bytes()
	maxBytes := p.consume4Bytes()
	isolationLevel := p.consumeByte()
	sessionID := p.consume4Bytes()
	sessionEpoch := p.consume4Bytes()

	var topics []FetchTopicReq
	topicLength := p.consumeUnsignedVarint() - 1
	for range topicLength {
		topics = append(topics, p.ParseFetchTopicReq())
	}

	var forgottenTopics []FetchForgotTopicReq
	forgottenTopicsLength := p.consumeUnsignedVarint() - 1
	for range forgottenTopicsLength {
		forgottenTopics = append(forgottenTopics, p.ParseFetchForgotTopicReq())
	}

	rackID := p.consumeCompactString()
	_ = p.consumeTags()

	return &FetchRequest{
		MaxWaitMS:       maxWaitMS,
		MinBytes:        minBytes,
		MaxBytes:        maxBytes,
		IsolationLevel:  isolationLevel,
		SessionID:       sessionID,
		SessionEpoch:    sessionEpoch,
		Topics:          topics,
		ForgottenTopics: forgottenTopics,
		RackID:          rackID,
	}
}

func (p *Parser) ParseFetchTopicReq() FetchTopicReq {
	topicID := p.consumeUUID()

	var partitions []FetchPartitionReq
	length := p.consumeUnsignedVarint() - 1
	for range length {
		partitions = append(partitions, p.ParseFetchPartitionReq())
	}
	_ = p.consumeTags()

	return FetchTopicReq{
		TopicID:    topicID,
		Partitions: partitions,
	}
}

func (p *Parser) ParseFetchPartitionReq() FetchPartitionReq {
	partition := p.consume4Bytes()
	currentLeaderEpoch := p.consume4Bytes()
	fetchOffset := p.consume8Bytes()
	lastFetchedEpoch := p.consume4Bytes()
	logStartOffset := p.consume8Bytes()
	partitionMaxBytes := p.consume4Bytes()
	_ = p.consumeTags()

	return FetchPartitionReq{
		PartitionIndex:     partition,
		CurrentLeaderEpoch: currentLeaderEpoch,
		FetchOffset:        fetchOffset,
		LastFetchedEpoch:   lastFetchedEpoch,
		LogStartOffset:     logStartOffset,
		PartitionMaxBytes:  partitionMaxBytes,
	}
}

func (p *Parser) ParseFetchForgotTopicReq() FetchForgotTopicReq {
	topicID := p.consumeUUID()

	var partitions []int32
	length := p.consumeUnsignedVarint() - 1
	for range length {
		partitions = append(partitions, p.consume4Bytes())
	}
	_ = p.consumeTags()

	return FetchForgotTopicReq{
		TopicID:    topicID,
		Partitions: partitions,
	}
}
