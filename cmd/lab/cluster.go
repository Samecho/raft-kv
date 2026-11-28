package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/Samecho/raft-kv/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type member struct {
	id, addr string
	conn     *grpc.ClientConn
	store    api.StoreClient
	control  api.ControlClient
	proc     *exec.Cmd
	exited   chan struct{}
	waitErr  error
}

type cluster struct {
	binary string
	dir    string
	nodes  []*member
}

func newCluster(binary string, size int) (*cluster, error) {
	dir, err := os.MkdirTemp("", "raft-kv-")
	if err != nil {
		return nil, err
	}
	c := &cluster{binary: binary, dir: dir}
	listeners := make([]net.Listener, 0, size)
	defer func() {
		for _, socket := range listeners {
			socket.Close()
		}
	}()
	for i := range size {
		socket, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			c.close()
			return nil, err
		}
		listeners = append(listeners, socket)
		addr := socket.Addr().String()
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			c.close()
			return nil, err
		}
		c.nodes = append(c.nodes, &member{
			id: string(rune('a' + i)), addr: addr, conn: conn,
			store: api.NewStoreClient(conn), control: api.NewControlClient(conn),
		})
	}
	return c, nil
}

func (c *cluster) startAll() error {
	for _, member := range c.nodes {
		if err := c.start(member); err != nil {
			return err
		}
	}
	return nil
}

func (c *cluster) start(m *member) error {
	var peers []string
	for _, other := range c.nodes {
		if other != m {
			peers = append(peers, other.id+"="+other.addr)
		}
	}
	m.conn.ResetConnectBackoff()
	proc := exec.Command(c.binary, "-id="+m.id, "-listen="+m.addr, "-peers="+strings.Join(peers, ","),
		"-wal="+filepath.Join(c.dir, m.id+".wal"), "-faults", "-crash-key=crash-before-reply")
	proc.Stderr = os.Stderr
	if err := proc.Start(); err != nil {
		return err
	}
	m.proc = proc
	m.exited = make(chan struct{})
	go func() {
		m.waitErr = proc.Wait()
		close(m.exited)
	}()
	return nil
}

func (m *member) stop() {
	if m.proc != nil {
		m.proc.Process.Kill()
		<-m.exited
		m.proc = nil
	}
}

func (c *cluster) close() {
	for _, m := range c.nodes {
		m.stop()
		m.conn.Close()
	}
	os.RemoveAll(c.dir)
}

func (c *cluster) leader(exclude *member) (*member, error) {
	for until := time.Now().Add(8 * time.Second); time.Now().Before(until); {
		var best *member
		var term uint64
		for _, m := range c.nodes {
			if m == exclude {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
			state, err := m.control.Status(ctx, &api.StatusRequest{})
			cancel()
			if err == nil && state.Role == "leader" && (best == nil || state.Term > term) {
				best, term = m, state.Term
			}
		}
		if best != nil {
			return best, nil
		}
		time.Sleep(8 * time.Millisecond)
	}
	return nil, errors.New("no leader within 8 seconds")
}

func (m *member) isolate(enabled bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := m.control.Isolate(ctx, &api.IsolateRequest{Enabled: enabled}); err != nil {
		return fmt.Errorf("set isolation on %s: %w", m.id, err)
	}
	return nil
}

func (c *cluster) rejoin() (*member, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	states := make([]*api.StatusReply, len(c.nodes))
	for ctx.Err() == nil {
		var leader *member
		var target *api.StatusReply
		for i, m := range c.nodes {
			probe, stop := context.WithTimeout(ctx, 25*time.Millisecond)
			state, _ := m.control.Status(probe, &api.StatusRequest{})
			stop()
			states[i] = state
			if state != nil && state.Role == "leader" && (target == nil || state.Term > target.Term) {
				leader, target = m, state
			}
		}
		if target != nil && target.Committed > 0 {
			ready := true
			for i, other := range states {
				if c.nodes[i] != leader && (other == nil || other.Role != "follower" ||
					other.Term != target.Term || other.Committed != target.Committed) {
					ready = false
					break
				}
			}
			if ready {
				return leader, nil
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil, fmt.Errorf("cluster did not rejoin: %v", states)
}
