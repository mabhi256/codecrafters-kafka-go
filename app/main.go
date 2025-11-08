package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
)

const ApiVersionsKey uint16 = 18
const DescribeTopicPartitionsKey uint16 = 75

type ApiRequest struct {
	apiKey        uint16
	apiVersion    uint16
	correlationId uint32
	topicRequest  *TopicRequest
}

type TopicRequest struct {
	topics                 []string
	responsePartitionLimit uint32
	cursor                 uint8
}

func main() {
	// fmt.Println("Logs from your program will appear here!")

	l, err := net.Listen("tcp", "0.0.0.0:9092")
	if err != nil {
		fmt.Println("Failed to bind to port 9092")
		os.Exit(1)
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting connection: ", err.Error())
			os.Exit(1)
		}

		go handleRequest(conn)
	}
}

func handleRequest(conn net.Conn) {
	defer conn.Close()

	for {
		req, err := readRequest(conn)
		if err != nil {
			if err == io.EOF {
				break
			}
			return
		}

		var body *bytes.Buffer // Actually header+body, named body just for convenience
		switch req.apiKey {
		case ApiVersionsKey:
			body = createApiVersionBody(req)
		case DescribeTopicPartitionsKey:
			body = createDescribeTopicPartitionsResponse(req)
		}

		response := new(bytes.Buffer)
		binary.Write(response, binary.BigEndian, uint32(body.Len()))
		response.Write(body.Bytes())

		_, err = conn.Write(response.Bytes())
		if err != nil {
			fmt.Println("Error writing response: ", err.Error())
			os.Exit(1)
		}
	}
}

func readRequest(conn net.Conn) (*ApiRequest, error) {
	// Read request message size
	messageSizeBytes := make([]byte, 4)
	_, err := conn.Read(messageSizeBytes)
	if err != nil {
		return nil, err
	}

	requestSize := binary.BigEndian.Uint32(messageSizeBytes)

	// Read request header
	requestBytes := make([]byte, requestSize)
	_, err = conn.Read(requestBytes)
	if err != nil {
		fmt.Println("Error reading message size: ", err.Error())
		return nil, err
	}
	apiKey := binary.BigEndian.Uint16(requestBytes[:2])
	apiVersion := binary.BigEndian.Uint16(requestBytes[2:4])
	correlationId := binary.BigEndian.Uint32(requestBytes[4:8])
	fmt.Println("apiKey:", apiKey)
	fmt.Println("apiVersion:", apiVersion)

	clientIdLength := binary.BigEndian.Uint16(requestBytes[8:10])
	fmt.Println("clientIdLength:", clientIdLength)

	clientId := requestBytes[10 : 10+clientIdLength]
	fmt.Println("clientId:", string(clientId))

	// 1 byte for tag buffer
	_ = requestBytes[10+clientIdLength]

	var topicRequest *TopicRequest
	if apiKey == DescribeTopicPartitionsKey {
		topicRequest = getTopicReq(requestBytes[10+clientIdLength+1:])
	}

	return &ApiRequest{
		apiKey:        apiKey,
		apiVersion:    apiVersion,
		correlationId: correlationId,
		topicRequest:  topicRequest,
	}, nil
}

func getTopicReq(body []byte) *TopicRequest {
	pos := 0
	topicArrayLength := body[pos] - 1
	pos++

	var topics []string
	for range topicArrayLength {
		topicNameLength := body[pos] - 1
		pos++

		topicNameBytes := body[pos : pos+int(topicNameLength)]
		topics = append(topics, string(topicNameBytes))
		pos += int(topicNameLength)

		pos++ // topic tag buffer
	}

	responsePartitionLimit := binary.BigEndian.Uint32(body[pos : pos+4])
	pos += 4

	cursor := body[pos]
	pos++

	pos++ // tag buffer

	return &TopicRequest{
		topics:                 topics,
		responsePartitionLimit: responsePartitionLimit,
		cursor:                 cursor,
	}
}

func createApiVersionBody(req *ApiRequest) *bytes.Buffer {
	// Build response header+body using bytes.Buffer
	body := new(bytes.Buffer)

	//------ Header ------
	binary.Write(body, binary.BigEndian, req.correlationId) // Correlation ID (4 bytes)

	//------ Body ------
	// 2 bytes for error_code
	var error_code uint16 = 0
	if req.apiVersion > 4 {
		error_code = 35 // UNSUPPORTED_VERSION
	}

	binary.Write(body, binary.BigEndian, error_code)

	// 1 byte for api_keys array length, n+1
	body.WriteByte(3)

	// ApiVersions entry
	binary.Write(body, binary.BigEndian, ApiVersionsKey) // api key (2 bytes)
	binary.Write(body, binary.BigEndian, uint16(0))      // min_version (2 bytes)
	binary.Write(body, binary.BigEndian, uint16(4))      // max_version (2 bytes)
	body.WriteByte(0x00)                                 // Tag Buffer (1 byte)

	// DescribeTopicPartitions entry
	binary.Write(body, binary.BigEndian, DescribeTopicPartitionsKey) // api key (2 bytes)
	binary.Write(body, binary.BigEndian, uint16(0))                  // min_version (2 bytes)
	binary.Write(body, binary.BigEndian, uint16(0))                  // max_version (2 bytes)
	body.WriteByte(0x00)                                             // Tag Buffer (1 byte)

	binary.Write(body, binary.BigEndian, uint32(0)) // throttle_time_ms (4 bytes)
	body.WriteByte(0x00)                            // Tag Buffer (1 byte)

	return body
}

func createDescribeTopicPartitionsResponse(req *ApiRequest) *bytes.Buffer {
	// Build response header+body using bytes.Buffer
	body := new(bytes.Buffer)

	//------ Header ------
	binary.Write(body, binary.BigEndian, req.correlationId) // Correlation ID (4 bytes)
	body.WriteByte(0x00)                                    // Tag Buffer (1 byte)

	//------ Body ------
	binary.Write(body, binary.BigEndian, uint32(0)) // throttle_time_ms (4 bytes)

	topics := req.topicRequest.topics
	body.WriteByte(byte(len(topics) + 1)) // 1 byte for length of the topics array + 1

	var error_code uint16 = 3 // UNKNOWN_TOPIC_OR_PARTITION
	for _, topic := range topics {
		binary.Write(body, binary.BigEndian, error_code) // 2 bytes for error_code

		body.WriteByte(byte(len(topic) + 1)) // 1 byte for topic name length + 1
		body.WriteString(topic)              // topic name itself

		body.Write(make([]byte, 16)) // null 16-byte UUID

		body.WriteByte(0x00) // 1 byte for isInternal boolean
		body.WriteByte(0x01) // partitions for this topic + 1

		binary.Write(body, binary.BigEndian, uint32(0)) // Topic Authorized Operations (4 bytes)

		body.WriteByte(0x00) // Tag Buffer (1 byte)
	}

	body.WriteByte(0xff) // Next Cursor (1 byte)
	body.WriteByte(0x00) // Tag Buffer (1 byte)

	return body
}
