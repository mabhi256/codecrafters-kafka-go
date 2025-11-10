package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"slices"

	"github.com/google/uuid"
)

const METADATA_FILEPATH = "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"

var TOPICS1 map[string]uuid.UUID
var TOPICS2 map[uuid.UUID]string
var PARTITIONS map[uuid.UUID][]PartitionValue
var RECORD_BATCH_BYTES []byte

func main() {
	// fmt.Println("Logs from your program will appear here!")

	l, err := net.Listen("tcp", "0.0.0.0:9092")
	if err != nil {
		fmt.Println("Failed to bind to port 9092")
		os.Exit(1)
	}

	// if len(os.Args) > 1 {
	// 	conf := os.Args[1]
	// 	fileBytes, err := os.ReadFile(conf)
	// 	if err != nil {
	// 		fmt.Println("Failed to read config file")
	// 		os.Exit(1)
	// 	}
	// 	fmt.Println("----- Config -----")
	// 	fmt.Println(string(fileBytes))
	// 	fmt.Println("------------------")
	// 	fmt.Println()
	// }

	// ignore if metadata file not found
	metadataBytes, err := os.ReadFile(METADATA_FILEPATH)
	if err == nil {
		parser := NewParser(metadataBytes)
		data := parser.ParseMetadata()
		TOPICS1, TOPICS2, PARTITIONS = getTopicsAndPartitions(data)
	}
	// fmt.Print(hex.Dump(metadataBytes))
	// fmt.Println("topics:", TOPICS1)
	// fmt.Println("partitions:", PARTITIONS)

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
		// Read request message size
		messageSizeBytes := make([]byte, 4)
		_, err := io.ReadFull(conn, messageSizeBytes)
		if err != nil {
			if err == io.EOF {
				break
			}
			return
		}

		requestSize := binary.BigEndian.Uint32(messageSizeBytes)

		// Read request header
		requestBytes := make([]byte, requestSize)
		_, err = io.ReadFull(conn, requestBytes)
		if err != nil {
			fmt.Println("Error reading message size: ", err.Error())
			return
		}

		parser := NewParser(requestBytes)
		header := parser.ParseRequestHeader()

		var response *bytes.Buffer
		switch header.apiKey {
		case API_VERSIONS_KEY:
			reqBody := parser.ParseApiVersionsRequest()
			fmt.Println("ApiVersions Request:", *reqBody)
			response = createApiVersionBody(header.correlationID, header.apiVersion)

		case DESCRIBE_TOPIC_PARTITIONS_KEY:
			reqBody := parser.ParseDescribeTopicPartitionsRequest()
			// fmt.Println("DescribeTopicPartitions Request:", *reqBody)
			response = createDescribeTopicPartitionsResponse(header.correlationID, reqBody.Topics)

		case FETCH_KEY:
			reqBody := parser.ParseFetchRequest()
			// fmt.Println("Fetch Request:", reqBody)
			response = createFetchBody(header.correlationID, reqBody.SessionID, reqBody.Topics)
		}

		binary.Write(conn, binary.BigEndian, uint32(response.Len()))
		_, err = conn.Write(response.Bytes())
		if err != nil {
			fmt.Println("Error writing response: ", err.Error())
			os.Exit(1)
		}
	}
}

func createApiVersionBody(correlationId int32, apiVersion int16) *bytes.Buffer {
	// Build response header+body using bytes.Buffer
	body := new(bytes.Buffer)

	//------ Header ------
	binary.Write(body, binary.BigEndian, correlationId) // Correlation ID (4 bytes)

	//------ Body ------
	// 2 bytes for error_code
	var error_code uint16 = 0
	if apiVersion > 4 {
		error_code = 35 // UNSUPPORTED_VERSION
	}

	binary.Write(body, binary.BigEndian, error_code)

	// 1 byte for api_keys array length, n+1
	body.WriteByte(4)

	// ApiVersions entry
	binary.Write(body, binary.BigEndian, API_VERSIONS_KEY) // api key (2 bytes)
	binary.Write(body, binary.BigEndian, uint16(0))        // min_version (2 bytes)
	binary.Write(body, binary.BigEndian, uint16(4))        // max_version (2 bytes)
	body.WriteByte(0x00)                                   // Tag Buffer (1 byte)

	// DescribeTopicPartitions entry
	binary.Write(body, binary.BigEndian, DESCRIBE_TOPIC_PARTITIONS_KEY) // api key (2 bytes)
	binary.Write(body, binary.BigEndian, uint16(0))                     // min_version (2 bytes)
	binary.Write(body, binary.BigEndian, uint16(0))                     // max_version (2 bytes)
	body.WriteByte(0x00)                                                // Tag Buffer (1 byte)

	// Fetch entry
	binary.Write(body, binary.BigEndian, FETCH_KEY)  // api key (2 bytes)
	binary.Write(body, binary.BigEndian, uint16(0))  // min_version (2 bytes)
	binary.Write(body, binary.BigEndian, uint16(16)) // max_version (2 bytes)
	body.WriteByte(0x00)

	binary.Write(body, binary.BigEndian, uint32(0)) // throttle_time_ms (4 bytes)
	body.WriteByte(0x00)                            // Tag Buffer (1 byte)

	return body
}

func createDescribeTopicPartitionsResponse(correlationId int32, reqTopics []string) *bytes.Buffer {
	// Build response header+body using bytes.Buffer
	body := new(bytes.Buffer)

	//------ Header ------
	binary.Write(body, binary.BigEndian, correlationId) // Correlation ID (4 bytes)
	body.WriteByte(0x00)                                // Tag Buffer (1 byte)

	//------ Body ------
	binary.Write(body, binary.BigEndian, uint32(0)) // throttle_time_ms (4 bytes)

	slices.Sort(reqTopics) // topics are sorted alphabetically by topic name

	arrayLengthBytes := encodeAsUnsignedVarint(len(reqTopics) + 1)
	body.Write(arrayLengthBytes) // unsigned varint, num of the requested topics + 1

	for _, topicName := range reqTopics {
		topicUUID, exists := TOPICS1[topicName]
		var error_code uint16 = 0
		if !exists {
			error_code = 3
			topicUUID = uuid.Nil
		}
		binary.Write(body, binary.BigEndian, error_code) // 2 bytes for error_code

		nameLengthBytes := encodeAsUnsignedVarint(len(topicName) + 1)
		body.Write(nameLengthBytes) // unsigned varint, topic name length + 1
		body.WriteString(topicName) // topic name itself

		body.Write(topicUUID[:])

		body.WriteByte(0x00) // 1 byte for isInternal boolean

		// Partitions Array
		partitions := PARTITIONS[topicUUID]
		partitionLengthBytes := encodeAsUnsignedVarint(len(partitions) + 1)
		body.Write(partitionLengthBytes) // unsigned varint, num of partitions + 1
		if exists {
			for _, partition := range partitions {
				binary.Write(body, binary.BigEndian, uint16(0))             // Partition Error Code
				binary.Write(body, binary.BigEndian, partition.PartitionID) // Partition Index (4-bytes)
				binary.Write(body, binary.BigEndian, partition.LeaderID)    // Leader ID (4-bytes)
				binary.Write(body, binary.BigEndian, partition.LeaderEpoch) // Leader Epoch (4-bytes)

				// Replica Nodes
				replicas := partition.ReplicaIDs
				replicaLengthBytes := encodeAsUnsignedVarint(len(replicas) + 1)
				body.Write(replicaLengthBytes) // unsigned varint, num of replicas + 1
				for _, replicaID := range replicas {
					binary.Write(body, binary.BigEndian, replicaID) // Replica Node (4-bytes)
				}

				// ISR Nodes
				isrIDs := partition.InSyncReplicaIDs
				isrLengthBytes := encodeAsUnsignedVarint(len(isrIDs) + 1)
				body.Write(isrLengthBytes) // unsigned varint, num of replicas + 1
				for _, isrID := range isrIDs {
					binary.Write(body, binary.BigEndian, isrID) // ISR Node (4-bytes)
				}

				// Tagged fields (not supported, just use 0)
				body.WriteByte(0x00) // Eligible Leader Replica IDs
				body.WriteByte(0x00) // Last Known ELRs
				body.WriteByte(0x00) // Offline Replicas

				body.WriteByte(0x00) // Tag Buffer (1 byte)
			}
		}

		binary.Write(body, binary.BigEndian, uint32(0)) // Topic Authorized Operations (4 bytes)

		body.WriteByte(0x00) // Tag Buffer (1 byte)
	}

	body.WriteByte(0xff) // Next Cursor (1 byte), null
	body.WriteByte(0x00) // Tag Buffer (1 byte)

	return body
}

func createFetchBody(correlationId int32, sessionID int32, topics []FetchTopicReq) *bytes.Buffer {
	body := new(bytes.Buffer)

	//------ Header ------
	binary.Write(body, binary.BigEndian, correlationId) // Correlation ID (4 bytes)
	body.WriteByte(0x00)                                // Tag Buffer (1 byte)

	//------ Body ------
	binary.Write(body, binary.BigEndian, uint32(0)) // throttle_time_ms (4 bytes)

	var error_code uint16 = 0
	binary.Write(body, binary.BigEndian, error_code) // 2 bytes for error_code

	binary.Write(body, binary.BigEndian, sessionID) // 2 bytes for session_id

	numTopics := encodeAsUnsignedVarint(len(topics) + 1)
	body.Write(numTopics) // unsigned varint, num of req topics + 1
	for _, topicReq := range topics {
		body.Write(topicReq.TopicID[:])

		numPartitions := encodeAsUnsignedVarint(len(topicReq.Partitions) + 1)
		body.Write(numPartitions)
		for _, partitionReq := range topicReq.Partitions {
			binary.Write(body, binary.BigEndian, int32(partitionReq.PartitionIndex))

			var partitionErrorCode uint16 = 0
			topicName, exists := TOPICS2[topicReq.TopicID]
			if !exists {
				partitionErrorCode = 100
			}
			binary.Write(body, binary.BigEndian, partitionErrorCode)

			binary.Write(body, binary.BigEndian, int64(0)) // high_watermark
			binary.Write(body, binary.BigEndian, int64(0)) // last_stable_offset
			binary.Write(body, binary.BigEndian, int64(0)) // log_start_offset

			body.WriteByte(0x00) // aborted_transactions null (1 byte)
			body.WriteByte(0x00) // preferred_read_replica

			var recordBytes []byte
			var err error
			if exists {
				logFilepath := fmt.Sprintf("/tmp/kraft-combined-logs/%s-%d/00000000000000000000.log", topicName, partitionReq.PartitionIndex)
				recordBytes, err = os.ReadFile(logFilepath)
				if err != nil {
					fmt.Println("Failed to read log file")
					os.Exit(1)
				}
				// fmt.Print(hex.Dump(recordBytes))
			}

			binary.Write(body, binary.BigEndian, int32(len(recordBytes)+1))
			if len(recordBytes) > 0 {
				body.Write(recordBytes)
			}

			body.WriteByte(0x00) // Tag Buffer (1 byte)
		}
		body.WriteByte(0x00) // Tag Buffer (1 byte)
	}
	body.WriteByte(0x00) // Tag Buffer (1 byte)

	return body
}

//	130 = 0b10000010    // input
//	0000001  0000010    // split to 7 bits
//	0000010  0000001    // convert to little-endian
//
// 1_0000010  0_0000001  // add continuation bits.
// 1000_0010  0000_0001  // bytes
func encodeAsUnsignedVarint(num int) []byte {
	var buf []byte

	for num >= 0x80 {
		bits := num & 0x7F  // last 7 bits
		bits |= bits | 0x80 // add continuation bit
		buf = append(buf, byte(bits))
		num = num >> 7
	}

	buf = append(buf, byte(num)) // last byte without continuation bit
	return buf
}
