package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
)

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
		// Read request message_size
		messageSizeBytes := make([]byte, 4)
		_, err := conn.Read(messageSizeBytes)
		if err != nil {
			if err == io.EOF {
				break
			}
			fmt.Println("Error reading message size: ", err.Error())
			return
		}

		requestSize := binary.BigEndian.Uint32(messageSizeBytes)
		fmt.Println("messageSize:", requestSize)

		// Read Header+body
		requestBytes := make([]byte, requestSize)
		_, err = conn.Read(requestBytes)
		if err != nil {
			fmt.Println("Error reading message size: ", err.Error())
			return
		}
		apiKey := binary.BigEndian.Uint16(requestBytes[:2])
		apiVersion := binary.BigEndian.Uint16(requestBytes[2:4])
		correlationId := binary.BigEndian.Uint32(requestBytes[4:8])
		fmt.Println("apiKey:", apiKey)
		fmt.Println("apiVersion:", apiVersion)

		// We only support API key 18(ApiVersions) and 75(DescribeTopicPartitions)
		// Build response body using bytes.Buffer
		body := new(bytes.Buffer)

		// Correlation ID (4 bytes)
		binary.Write(body, binary.BigEndian, correlationId)

		// 2 bytes for error_code
		error_code := 0
		if apiVersion > 4 {
			error_code = 35
		}
		binary.Write(body, binary.BigEndian, uint16(error_code))

		// 1 byte for api_keys array length, n+1
		body.WriteByte(3)

		// ApiVersions api key entry
		binary.Write(body, binary.BigEndian, apiKey)    // api key (2 bytes)
		binary.Write(body, binary.BigEndian, uint16(0)) // min_version (2 bytes)
		binary.Write(body, binary.BigEndian, uint16(4)) // max_version (2 bytes)
		body.WriteByte(0x00)                            // TAG_BUFFER (1 byte)

		// DescribeTopicPartitions api key entry
		binary.Write(body, binary.BigEndian, uint16(75)) // api key (2 bytes)
		binary.Write(body, binary.BigEndian, uint16(0))  // min_version (2 bytes)
		binary.Write(body, binary.BigEndian, uint16(0))  // max_version (2 bytes)
		body.WriteByte(0x00)                             // TAG_BUFFER (1 byte)

		binary.Write(body, binary.BigEndian, uint32(0)) // throttle_time_ms (4 bytes)
		body.WriteByte(0x00)                            // TAG_BUFFER (1 byte)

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
