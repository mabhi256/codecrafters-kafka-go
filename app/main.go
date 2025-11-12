package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"

	"github.com/google/uuid"
)

const METADATA_FILEPATH = "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"

var TopicNameMap map[string]uuid.UUID
var TopicIDMap map[uuid.UUID]string
var PartitionMap map[uuid.UUID]map[int32]PartitionRecord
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

	// logDir := "/tmp/kraft-combined-logs"
	// dirEntry, _ := os.ReadDir(logDir)
	// for _, entry := range dirEntry {
	// 	fmt.Println(entry.Name())
	// }

	// ignore if metadata file not found
	metadataBytes, err := os.ReadFile(METADATA_FILEPATH)
	if err == nil {
		buf := bytes.NewBuffer(metadataBytes)
		data := parseRecordBatchArray(buf, true)
		TopicNameMap, TopicIDMap, PartitionMap = getTopicsAndPartitions(data)

		// fmt.Print(hex.Dump(metadataBytes))
		// jsonData, _ := json.MarshalIndent(data, "", "  ")
		// fmt.Println("metadata:", string(jsonData))
		// fmt.Println("topics:", TOPICS1)
		// fmt.Println("partitions:", PARTITIONS)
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
		var messageSize int32
		err := binary.Read(conn, binary.BigEndian, &messageSize)
		if err != nil {
			if err == io.EOF {
				break
			}
			return
		}

		requestBytes := make([]byte, messageSize)
		_, err = io.ReadFull(conn, requestBytes)
		if err != nil {
			fmt.Println("Error reading request:", err.Error())
			return
		}
		buf := bytes.NewBuffer(requestBytes)

		header := parseRequestHeader(buf)

		var response *bytes.Buffer
		switch header.apiKey {
		case API_VERSIONS_KEY:
			reqBody := parseApiVersionsRequest(buf)
			fmt.Println("ApiVersions Request:", *reqBody)
			response = createApiVersionResponse(header)

		case DESCRIBE_TOPIC_PARTITIONS_KEY:
			reqBody := parseDescribeTopicPartitionsRequest(buf)
			// fmt.Println("DescribeTopicPartitions Request:", *reqBody)
			response = createDescribeTopicPartitionsResponse(header.correlationID, reqBody)

		case FETCH_KEY:
			reqBody := parseFetchRequest(buf)
			// fmt.Println("Fetch Request:", reqBody)
			response = createFetchResponse(header.correlationID, reqBody)

		case PRODUCE_KEY:
			reqBody := parseProduceRequest(buf)
			// fmt.Println(hex.Dump(requestBytes))
			// fmt.Println("Produce Request:", reqBody)
			response = createProduceResponse(header.correlationID, reqBody)
		}

		binary.Write(conn, binary.BigEndian, uint32(response.Len()))
		_, err = conn.Write(response.Bytes())
		if err != nil {
			fmt.Println("Error writing response: ", err.Error())
			os.Exit(1)
		}
	}
}
