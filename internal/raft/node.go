package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Samecho/raft-kv/api"
	"github.com/Samecho/raft-kv/internal/wal"
)

var (
	ErrNotLeader = errors.New("not the leader")
	ErrStopped   = errors.New("node stopped")
)

const (
	heartbeat = 45 * time.Millisecond
	rpcLimit  = 100 * time.Millisecond
)

type Command struct {
	Op, Key, Value string
}

type Result struct {
	Value string
	Found bool
}

type Status struct {
	ID, Role  string
	Term      uint64
	Committed int
}

type proposalResult struct {
	value Result
	err   error
}

type peer struct {
	id     string
	client api.ConsensusClient
	wake   chan struct{}
	next   int
	match  int
}

type Node struct {
	mu     sync.Mutex
	ctx    context.Context
	stop   context.CancelFunc
	wg     sync.WaitGroup
	id     string
	peers  []*peer
	quorum int
	disk   *wal.Log

	hard     wal.HardState
	entries  []wal.Entry // Index zero is the sentinel and lives only in memory.
	role     string
	deadline time.Time
	commit   int
	applied  int
	data     map[string]string
	pending  map[int]chan proposalResult
	failed   error
	isolated bool
}

func Open(id string, peers map[string]api.ConsensusClient, path string) (*Node, error) {
	if id == "" || (len(peers) != 0 && len(peers) != 2) {
		return nil, errors.New("expected a node ID and zero or two peers")
	}
	for peerID, client := range peers {
		if peerID == "" || peerID == id || client == nil {
			return nil, fmt.Errorf("invalid peer %q", peerID)
		}
	}
	disk, state, err := wal.Open(path)
	if err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(context.Background())
	n := &Node{
		ctx: ctx, stop: stop, id: id, disk: disk, hard: state.Hard,
		entries: append([]wal.Entry{{}}, state.Entries...),
		quorum:  (len(peers)+1)/2 + 1, role: "follower",
		data: make(map[string]string), pending: make(map[int]chan proposalResult),
	}
	n.resetElection()
	for id, client := range peers {
		n.peers = append(n.peers, &peer{id: id, client: client, wake: make(chan struct{}, 1)})
	}
	for _, p := range n.peers {
		n.wg.Go(func() { n.replicationLoop(p) })
	}
	n.wg.Go(n.clock)
	return n, nil
}

func (n *Node) Close() error {
	n.mu.Lock()
	n.stop()
	n.rejectPending(ErrStopped)
	n.mu.Unlock()
	n.wg.Wait()
	return n.disk.Close()
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{ID: n.id, Role: n.role, Term: n.hard.Term, Committed: n.commit}
}

func (n *Node) Isolate(enabled bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.isolated = enabled
	if !enabled {
		n.signalPeers()
	}
}

func (n *Node) Execute(ctx context.Context, command Command) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	n.mu.Lock()
	if err := n.available(); err != nil {
		n.mu.Unlock()
		return Result{}, err
	}
	if n.role != "leader" {
		n.mu.Unlock()
		return Result{}, ErrNotLeader
	}
	entry := wal.Entry{Term: n.hard.Term, Op: command.Op, Key: command.Key, Value: command.Value}
	index := len(n.entries)
	if err := n.replace(index, []wal.Entry{entry}); err != nil {
		n.mu.Unlock()
		return Result{}, err
	}
	wait := make(chan proposalResult, 1)
	n.pending[index] = wait
	n.advanceCommit()
	n.signalPeers()
	n.mu.Unlock()

	select {
	case reply := <-wait:
		return reply.value, reply.err
	case <-ctx.Done():
		n.mu.Lock()
		if n.pending[index] == wait {
			delete(n.pending, index)
		}
		n.mu.Unlock()
		return Result{}, ctx.Err()
	}
}

func (n *Node) available() error {
	if n.failed != nil {
		return n.failed
	}
	if n.ctx.Err() != nil {
		return ErrStopped
	}
	return nil
}

func (n *Node) fail(err error) error {
	n.failed = err
	n.role = "failed"
	n.rejectPending(err)
	n.stop()
	return err
}

func (n *Node) save(term uint64, voted string) error {
	state := wal.HardState{Term: term, Voted: voted}
	if n.hard == state {
		return nil
	}
	if err := n.disk.Save(state); err != nil {
		return n.fail(fmt.Errorf("persist term and vote: %w", err))
	}
	n.hard = state
	return nil
}

func (n *Node) replace(index int, entries []wal.Entry) error {
	if err := n.disk.Replace(index-1, entries); err != nil {
		return n.fail(fmt.Errorf("persist log suffix: %w", err))
	}
	n.entries = append(n.entries[:index], entries...)
	return nil
}

func (n *Node) rejectPending(err error) {
	for i, wait := range n.pending {
		wait <- proposalResult{err: err}
		delete(n.pending, i)
	}
}

func (n *Node) follower(term uint64) error {
	if term > n.hard.Term {
		if err := n.save(term, ""); err != nil {
			return err
		}
	}
	if n.role != "follower" {
		n.rejectPending(ErrNotLeader)
		n.role = "follower"
	}
	return nil
}

func (n *Node) resetElection() {
	n.deadline = time.Now().Add(250*time.Millisecond + time.Duration(rand.IntN(250))*time.Millisecond)
}

func (n *Node) clock() {
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case now := <-ticker.C:
			n.mu.Lock()
			if n.available() == nil && n.role != "leader" && !now.Before(n.deadline) {
				n.startElection()
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) startElection() {
	n.resetElection()
	if n.isolated {
		return
	}
	term := n.hard.Term + 1
	if n.save(term, n.id) != nil {
		return
	}
	n.role = "candidate"
	if n.quorum == 1 {
		n.becomeLeader()
		return
	}
	last := len(n.entries) - 1
	request := &api.VoteRequest{
		Candidate: n.id, Term: term, LastIndex: uint64(last), LastTerm: n.entries[last].Term,
	}
	votes := 1
	for _, p := range n.peers {
		n.wg.Go(func() {
			ctx, cancel := context.WithTimeout(n.ctx, rpcLimit)
			defer cancel()
			reply, err := p.client.RequestVote(ctx, request)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.available() != nil || n.isolated {
				return
			}
			if reply.Term > n.hard.Term {
				n.follower(reply.Term)
				return
			}
			if n.role == "candidate" && n.hard.Term == term && reply.Granted {
				votes++
				if votes == n.quorum {
					n.becomeLeader()
				}
			}
		})
	}
}

func (n *Node) becomeLeader() {
	for _, p := range n.peers {
		p.next, p.match = len(n.entries), 0
	}
	// Committing this term's no-op also commits the prefix recovered from disk.
	if n.replace(len(n.entries), []wal.Entry{{Term: n.hard.Term, Op: "noop"}}) != nil {
		return
	}
	n.role = "leader"
	n.advanceCommit()
	n.signalPeers()
}

func (n *Node) signalPeers() {
	for _, p := range n.peers {
		select {
		case p.wake <- struct{}{}:
		default:
		}
	}
}

func (n *Node) advanceCommit() {
	for i := len(n.entries) - 1; i > n.commit && n.entries[i].Term == n.hard.Term; i-- {
		replicated := 1
		for _, p := range n.peers {
			if p.match >= i {
				replicated++
			}
		}
		if replicated >= n.quorum {
			n.commit = i
			n.apply()
			n.signalPeers()
			return
		}
	}
}

func (n *Node) apply() {
	for n.applied < n.commit {
		n.applied++
		entry := n.entries[n.applied]
		var result Result
		switch entry.Op {
		case "get":
			result.Value, result.Found = n.data[entry.Key]
		case "put":
			n.data[entry.Key] = entry.Value
		case "delete":
			delete(n.data, entry.Key)
		}
		if wait := n.pending[n.applied]; wait != nil {
			wait <- proposalResult{value: result}
			delete(n.pending, n.applied)
		}
	}
}
