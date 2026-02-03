package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"

	pb "grpc-kvstore/proto"

	"google.golang.org/grpc"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatalf("Usage: go run client/main.go <server_port>")
	}

	port := os.Args[1]
	serverAddr := "localhost:" + port

	conn, err := grpc.Dial(serverAddr, grpc.WithInsecure(), grpc.WithBlock(), grpc.WithTimeout(5*time.Second))
	if err != nil {
		log.Fatalf("Failed to connect to server at %s: %v", serverAddr, err)
	}
	defer conn.Close()

	client := pb.NewKVStoreClient(conn)

	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}

		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		parts := strings.Fields(line)
		command := parts[0]

		switch command {
		case "put":
			if len(parts) < 3 {
				fmt.Println("Usage: put <key> <value>")
				continue
			}
			key := parts[1]
			value := strings.Join(parts[2:], " ")

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			ack, err := client.Put(ctx, &pb.KeyValue{Key: key, Value: value})
			cancel()

			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Println(ack.Message)
			}

		case "get":
			if len(parts) < 2 {
				fmt.Println("Usage: get <key>")
				continue
			}
			key := parts[1]

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			value, err := client.Get(ctx, &pb.Key{Key: key})
			cancel()

			if err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Printf("%s = %s\n", key, value.Value)
			}

		case "list":
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			stream, err := client.List(ctx, &pb.Empty{})
			if err != nil {
				fmt.Printf("Error: %v\n", err)
				cancel()
				continue
			}

			for {
				kv, err := stream.Recv()
				if err == io.EOF {
					break
				}
				if err != nil {
					fmt.Printf("Error receiving: %v\n", err)
					break
				}
				fmt.Printf("%s = %s\n", kv.Key, kv.Value)
			}
			cancel()

		case "exit":
			fmt.Println("Goodbye!")
			return

		default:
			fmt.Println("Commands: put/get/list/exit")
		}
	}

	if err := scanner.Err(); err != nil {
		log.Printf("Error reading input: %v", err)
	}
}
