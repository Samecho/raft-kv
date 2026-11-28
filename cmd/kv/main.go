package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/Samecho/raft-kv/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func main() {
	endpoints := flag.String("nodes", "127.0.0.1:7401,127.0.0.1:7402,127.0.0.1:7403", "comma-separated gRPC endpoints")
	flag.Parse()
	if flag.NArg() < 2 || flag.NArg() > 3 || (flag.Arg(0) == "put") != (flag.NArg() == 3) {
		log.Fatal("usage: kv [-nodes addresses] get KEY | put KEY VALUE | delete KEY")
	}
	command := &api.Command{Op: flag.Arg(0), Key: flag.Arg(1), Value: flag.Arg(2)}
	result, err := execute(strings.Split(*endpoints, ","), command)
	if err != nil {
		log.Fatal(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		log.Fatal(err)
	}
}

func execute(endpoints []string, command *api.Command) (*api.Result, error) {
	for _, endpoint := range endpoints {
		conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		reply, err := api.NewStoreClient(conn).Execute(ctx, command)
		cancel()
		conn.Close()
		if err == nil {
			return reply, nil
		}
		if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "not the leader" {
			return nil, fmt.Errorf("%s: %w", endpoint, err)
		}
	}
	return nil, fmt.Errorf("none of the %d nodes is leader", len(endpoints))
}
