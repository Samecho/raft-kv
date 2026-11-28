package raft

import (
	"context"
	"time"

	"github.com/Samecho/raft-kv/api"
	"github.com/Samecho/raft-kv/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const appendBatch = 32

func (n *Node) RequestVote(_ context.Context, request *api.VoteRequest) (*api.VoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.acceptPeer(request.Candidate); err != nil {
		return nil, err
	}
	if request.Term > n.hard.Term {
		if err := n.follower(request.Term); err != nil {
			return nil, err
		}
	}
	reply := &api.VoteReply{Term: n.hard.Term}
	if request.Term != n.hard.Term || (n.hard.Voted != "" && n.hard.Voted != request.Candidate) {
		return reply, nil
	}
	last := len(n.entries) - 1
	lastTerm := n.entries[last].Term
	if request.LastTerm < lastTerm || (request.LastTerm == lastTerm && request.LastIndex < uint64(last)) {
		return reply, nil
	}
	if err := n.save(request.Term, request.Candidate); err != nil {
		return nil, err
	}
	n.resetElection()
	reply.Granted = true
	return reply, nil
}

func (n *Node) AppendEntries(_ context.Context, request *api.AppendRequest) (*api.AppendReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.acceptPeer(request.Leader); err != nil {
		return nil, err
	}
	if request.Term < n.hard.Term {
		return &api.AppendReply{Term: n.hard.Term}, nil
	}
	if err := n.follower(request.Term); err != nil {
		return nil, err
	}
	n.resetElection()
	reply := &api.AppendReply{Term: n.hard.Term}
	if request.PrevIndex >= uint64(len(n.entries)) {
		reply.RetryIndex = uint64(len(n.entries))
		return reply, nil
	}
	prev := int(request.PrevIndex)
	if term := n.entries[prev].Term; term != request.PrevTerm {
		first := prev
		for first > 1 && n.entries[first-1].Term == term {
			first--
		}
		reply.RetryIndex = uint64(first)
		return reply, nil
	}
	for i, incoming := range request.Entries {
		index := prev + 1 + i
		if index < len(n.entries) && n.entries[index].Term == incoming.Term {
			continue
		}
		if index <= n.commit {
			return nil, status.Error(codes.FailedPrecondition, "cannot replace committed entries")
		}
		suffix := make([]wal.Entry, 0, len(request.Entries)-i)
		for _, entry := range request.Entries[i:] {
			suffix = append(suffix, wal.Entry{Term: entry.Term, Op: entry.Op, Key: entry.Key, Value: entry.Value})
		}
		if err := n.replace(index, suffix); err != nil {
			return nil, err
		}
		break
	}
	matched := prev + len(request.Entries)
	if commit := min(request.Commit, uint64(matched)); commit > uint64(n.commit) {
		n.commit = int(commit)
		n.apply()
	}
	reply.Success = true
	return reply, nil
}

func (n *Node) acceptPeer(id string) error {
	if err := n.available(); err != nil {
		return err
	}
	if n.isolated {
		return status.Error(codes.Unavailable, "node is isolated")
	}
	for _, p := range n.peers {
		if p.id == id {
			return nil
		}
	}
	return status.Error(codes.PermissionDenied, "unknown peer")
}

func (n *Node) replicationLoop(p *peer) {
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-p.wake:
		case <-ticker.C:
		}
		for n.replicate(p) {
		}
	}
}

func (n *Node) replicate(p *peer) bool {
	n.mu.Lock()
	if n.available() != nil || n.role != "leader" || n.isolated {
		n.mu.Unlock()
		return false
	}
	prev := p.next - 1
	request := &api.AppendRequest{
		Leader: n.id, Term: n.hard.Term, PrevIndex: uint64(prev),
		PrevTerm: n.entries[prev].Term, Commit: uint64(n.commit),
	}
	for _, entry := range n.entries[p.next:min(len(n.entries), p.next+appendBatch)] {
		request.Entries = append(request.Entries, &api.LogEntry{
			Term: entry.Term, Op: entry.Op, Key: entry.Key, Value: entry.Value,
		})
	}
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(n.ctx, rpcLimit)
	reply, err := p.client.AppendEntries(ctx, request)
	cancel()
	if err != nil {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.available() != nil || n.isolated {
		return false
	}
	if reply.Term > n.hard.Term {
		n.follower(reply.Term)
		return false
	}
	if n.role != "leader" || n.hard.Term != request.Term {
		return false
	}
	if !reply.Success {
		if p.next == 1 {
			return false
		}
		p.next = max(1, min(p.next-1, int(reply.RetryIndex)))
		return true
	}
	p.match = prev + len(request.Entries)
	p.next = p.match + 1
	n.advanceCommit()
	return p.next < len(n.entries)
}
