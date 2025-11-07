package main

import (
	"encoding/binary"
	"fmt"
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
	conn, err := l.Accept()
	if err != nil {
		fmt.Println("Error accepting connection: ", err.Error())
		os.Exit(1)
	}

	// Read message_size
	messageSizeBytes := make([]byte, 4)
	_, err = conn.Read(messageSizeBytes)
	if err != nil {
		fmt.Println("Error reading message size: ", err.Error())
		os.Exit(1)
	}
	messageSize := binary.BigEndian.Uint32(messageSizeBytes)

	// Read Header
	headerBytes := make([]byte, 8)
	_, err = conn.Read(headerBytes)
	if err != nil {
		fmt.Println("Error reading message size: ", err.Error())
		os.Exit(1)
	}
	correlationId := binary.BigEndian.Uint32(headerBytes[4:])

	response := make([]byte, 8)

	// 4 bytes for message_size
	binary.BigEndian.PutUint32(response[0:4], messageSize)
	// 4 bytes for the correlation_id
	binary.BigEndian.PutUint32(response[4:], correlationId)

	_, err = conn.Write(response)
	if err != nil {
		fmt.Println("Error writing response: ", err.Error())
		os.Exit(1)
	}
}
