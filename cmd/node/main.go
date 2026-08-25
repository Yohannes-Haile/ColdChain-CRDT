package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"

	"coldchain-crdt/pkg/node"
)

func main() {
	var port int
	var nodeID string

	flag.IntVar(&port, "port", 8080, "Port to listen on")
	flag.StringVar(&nodeID, "id", "", "Unique Node ID (required)")
	flag.Parse()

	if nodeID == "" {
		fmt.Println("Error: -id flag is required")
		flag.Usage()
		os.Exit(1)
	}

	n := node.NewNode(nodeID)
	mux := http.NewServeMux()
	n.RegisterHandlers(mux)

	addr := fmt.Sprintf(":%d", port)
	log.Printf("Node %s starting on %s...", nodeID, addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
