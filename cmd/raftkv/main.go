package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/Samecho/raft-kv/api"
	"github.com/Samecho/raft-kv/internal/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type server struct {
	api.UnimplementedConsensusServer
	api.UnimplementedStoreServer
	api.UnimplementedControlServer

	node     *raft.Node
	control  bool
	crashKey string
}

func (s *server) RequestVote(ctx context.Context, request *api.VoteRequest) (*api.VoteReply, error) {
	return s.node.RequestVote(ctx, request)
}

func (s *server) AppendEntries(ctx context.Context, request *api.AppendRequest) (*api.AppendReply, error) {
	return s.node.AppendEntries(ctx, request)
}

func (s *server) Execute(ctx context.Context, command *api.Command) (*api.Result, error) {
	switch command.Op {
	case "get", "put", "delete":
	default:
		return nil, status.Error(codes.InvalidArgument, "operation must be get, put, or delete")
	}
	if len(command.Key) == 0 || len(command.Key) > 256 || len(command.Value) > 4096 {
		return nil, status.Error(codes.InvalidArgument, "key must be 1–256 bytes and value at most 4096 bytes")
	}
	result, err := s.node.Execute(ctx, raft.Command{Op: command.Op, Key: command.Key, Value: command.Value})
	switch {
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrStopped):
		return nil, status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return nil, status.FromContextError(err).Err()
	case err != nil:
		log.Printf("execute: %v", err)
		return nil, status.Error(codes.Internal, "storage error")
	}
	if s.crashKey != "" && command.Op == "put" && command.Key == s.crashKey {
		os.Exit(86)
	}
	return &api.Result{Value: result.Value, Found: result.Found}, nil
}

func (s *server) Status(context.Context, *api.StatusRequest) (*api.StatusReply, error) {
	state := s.node.Status()
	return &api.StatusReply{Id: state.ID, Role: state.Role, Term: state.Term, Committed: uint64(state.Committed)}, nil
}

func (s *server) Isolate(ctx context.Context, request *api.IsolateRequest) (*api.StatusReply, error) {
	if !s.control {
		return nil, status.Error(codes.PermissionDenied, "fault injection is disabled")
	}
	s.node.Isolate(request.Enabled)
	return s.Status(ctx, nil)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	id := flag.String("id", "a", "node ID")
	addr := flag.String("listen", "127.0.0.1:7400", "listen address")
	spec := flag.String("peers", "", "comma-separated peer ID=address pairs")
	path := flag.String("wal", "data/node.wal", "WAL path")
	control := flag.Bool("faults", false, "enable peer isolation and crash injection")
	crash := flag.String("crash-key", "", "exit after committing a put to this key")
	flag.Parse()
	if *crash != "" && !*control {
		return errors.New("-crash-key requires -faults")
	}

	peers := make(map[string]api.ConsensusClient)
	if *spec != "" {
		for _, item := range strings.Split(*spec, ",") {
			name, endpoint, ok := strings.Cut(item, "=")
			if !ok || name == "" || endpoint == "" || peers[name] != nil {
				return fmt.Errorf("invalid peer %q", item)
			}
			conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return err
			}
			defer conn.Close()
			peers[name] = api.NewConsensusClient(conn)
		}
	}
	if err := os.MkdirAll(filepath.Dir(*path), 0700); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	defer listener.Close()

	node, err := raft.Open(*id, peers, *path)
	if err != nil {
		return err
	}
	defer node.Close()
	service := &server{node: node, control: *control, crashKey: *crash}
	rpc := grpc.NewServer()
	api.RegisterConsensusServer(rpc, service)
	api.RegisterStoreServer(rpc, service)
	api.RegisterControlServer(rpc, service)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	go func() {
		<-ctx.Done()
		rpc.Stop()
	}()
	log.Printf("%s listening on %s", *id, listener.Addr())
	return rpc.Serve(listener)
}
