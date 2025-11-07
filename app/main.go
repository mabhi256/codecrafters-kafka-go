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
	apiVersion := binary.BigEndian.Uint16(headerBytes[2:4])
	fmt.Println("apiVersion", apiVersion)
	correlationId := binary.BigEndian.Uint32(headerBytes[4:])

	response := make([]byte, 10)

	// 4 bytes for message_size
	binary.BigEndian.PutUint32(response[0:4], messageSize)
	// 4 bytes for the correlation_id
	binary.BigEndian.PutUint32(response[4:8], correlationId)
	// hardcoded error_code
	error_code := 0
	if apiVersion > 4 {
		error_code = 35
	}
	binary.BigEndian.PutUint16(response[8:], uint16(error_code))

	_, err = conn.Write(response)
	if err != nil {
		fmt.Println("Error writing response: ", err.Error())
		os.Exit(1)
	}
}
