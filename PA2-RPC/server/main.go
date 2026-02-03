package main

import (
	"context"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	pb "grpc-kvstore/proto"

	"google.golang.org/grpc"
)

type server struct {
	pb.UnimplementedKVStoreServer
	mu    sync.RWMutex
	store map[string]string
	port  string
	peers []string
}

func newServer(port string, peers []string) *server {
	return &server{
		store: make(map[string]string),
		port:  port,
		peers: peers,
	}
}

func (s *server) Put(ctx context.Context, kv *pb.KeyValue) (*pb.Ack, error) {
	s.mu.Lock()
	s.store[kv.Key] = kv.Value
	s.mu.Unlock()

	log.Printf("Stored locally: %s = %s", kv.Key, kv.Value)

	for _, peerAddr := range s.peers {
		go func(addr string) {
			conn, err := grpc.Dial("localhost:"+addr, grpc.WithInsecure(), grpc.WithBlock(), grpc.WithTimeout(2*time.Second))
			if err != nil {
				log.Printf("Failed to connect to peer %s: %v", addr, err)
				return
			}
			defer conn.Close()

			client := pb.NewKVStoreClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			_, err = client.Replicate(ctx, kv)
			if err != nil {
				log.Printf("Failed to replicate to peer %s: %v", addr, err)
			} else {
				log.Printf("Replicated to peer %s", addr)
			}
		}(peerAddr)
	}

	return &pb.Ack{Success: true, Message: "Stored and replicated"}, nil
}

func (s *server) Get(ctx context.Context, key *pb.Key) (*pb.Value, error) {
	s.mu.RLock()
	value, exists := s.store[key.Key]
	s.mu.RUnlock()

	if !exists {
		return &pb.Value{Value: ""}, nil
	}

	return &pb.Value{Value: value}, nil
}

func (s *server) List(empty *pb.Empty, stream pb.KVStore_ListServer) error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for key, value := range s.store {
		if err := stream.Send(&pb.KeyValue{Key: key, Value: value}); err != nil {
			return err
		}
	}

	return nil
}

func (s *server) Replicate(ctx context.Context, kv *pb.KeyValue) (*pb.Ack, error) {
	s.mu.Lock()
	s.store[kv.Key] = kv.Value
	s.mu.Unlock()

	log.Printf("Replicated from peer: %s = %s", kv.Key, kv.Value)

	return &pb.Ack{Success: true, Message: "Replicated"}, nil
}

func main() {
	if len(os.Args) < 3 {
		log.Fatalf("Usage: go run server/main.go <port> <peer_ports>")
	}

	port := os.Args[1]
	peersStr := os.Args[2]
	peers := strings.Split(peersStr, ",")

	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("Failed to listen on port %s: %v", port, err)
	}

	s := grpc.NewServer()
	kvServer := newServer(port, peers)
	pb.RegisterKVStoreServer(s, kvServer)

	log.Printf("Server listening on port %s with peers %v", port, peers)

	if err := s.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
