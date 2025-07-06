package main

import (
	"bytes"
	"log"

	"github.com/zaibon/dfs/client"
)

func main() {
	client, err := client.NewDFSClient("localhost:50051")
	if err != nil {
		log.Fatalf("failed to create DFS client: %v", err)
	}

	initialData := []byte("Hello, DFS!")
	err = client.Create("example.txt", initialData)
	if err != nil {
		log.Fatalf("failed to create file: %v", err)
	}

	log.Println("File created successfully in DFS")

	// Example of reading a file
	data, err := client.Read("example.txt")
	if err != nil {
		log.Fatalf("failed to read file: %v", err)
	}
	log.Printf("Read data: %s", data)

	if bytes.Compare(initialData, data) != 0 {
		log.Fatalf("Data mismatch: expected %s, got %s", initialData, data)
	} else {
		log.Println("Data matches successfully!")
	}
}
