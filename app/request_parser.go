package main

import "github.com/google/uuid"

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
	clientID      string // compact string
	clientVersion string // compact string
	// tag buffer
}

func (p *Parser) ParseApiVersionsRequest() *ApiVersionsRequest {
	clientID := p.consumeCompactString()
	clientVersion := p.consumeCompactString()
	_ = p.consumeTags()

	return &ApiVersionsRequest{
		clientID:      clientID,
		clientVersion: clientVersion,
	}
}

// ----- DescribeTopicPartitions -----

type DescribeTopicPartitionsRequest struct {
	topics             []string
	respPartitionLimit int32
	cursor             int8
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
		topics:             topics,
		respPartitionLimit: respPartitionLimit,
		cursor:             cursor,
	}
}

// ----- Fetch -----

type FetchRequest struct {
	maxWaitMS       int32
	minBytes        int32
	maxBytes        int32
	isolationLevel  int8
	sessionID       int32
	sessionEpoch    int32
	topics          []FetchTopicReq
	forgottenTopics []FetchForgotTopicReq
	rackID          string
	// tag buffer
}

type FetchTopicReq struct {
	topicID    uuid.UUID
	partitions []FetchPartitionReq
	// tag buffer
}

type FetchForgotTopicReq struct {
	topicID    uuid.UUID
	partitions []int32
	// tag buffer
}

type FetchPartitionReq struct {
	partition          int32
	currentLeaderEpoch int32
	fetchOffset        int64
	lastFetchedEpoch   int32
	logStartOffset     int64
	partitionMaxBytes  int32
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
		maxWaitMS:       maxWaitMS,
		minBytes:        minBytes,
		maxBytes:        maxBytes,
		isolationLevel:  isolationLevel,
		sessionID:       sessionID,
		sessionEpoch:    sessionEpoch,
		topics:          topics,
		forgottenTopics: forgottenTopics,
		rackID:          rackID,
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
		topicID:    topicID,
		partitions: partitions,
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
		partition:          partition,
		currentLeaderEpoch: currentLeaderEpoch,
		fetchOffset:        fetchOffset,
		lastFetchedEpoch:   lastFetchedEpoch,
		logStartOffset:     logStartOffset,
		partitionMaxBytes:  partitionMaxBytes,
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
		topicID:    topicID,
		partitions: partitions,
	}
}
