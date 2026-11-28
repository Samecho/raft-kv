package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Samecho/raft-kv/api"
)

const requestLimit = 500 * time.Millisecond

type faultResult struct {
	Seed            uint64  `json:"seed"`
	Operations      int     `json:"operations"`
	Acknowledged    int     `json:"acknowledged_puts_recovered"`
	FailoverMS      float64 `json:"leader_kill_ms"`
	PartitionMS     float64 `json:"partition_until_write_ms"`
	MinorityAck     int     `json:"minority_acknowledgments"`
	CrashBeforeAck  bool    `json:"committed_write_recovered_without_reply"`
	Linearizability string  `json:"porcupine"`
}

type benchmark struct {
	Nodes      int     `json:"nodes"`
	Operations int     `json:"operations"`
	OpsPerSec  float64 `json:"ops_per_second"`
	P99MS      float64 `json:"p99_ms"`
}

func main() {
	binary := flag.String("node", "raftkv", "path to raftkv executable")
	out := flag.String("out", "out", "directory for measurements")
	rounds := flag.Int("rounds", 5, "fresh runs per configuration")
	seed := flag.Uint64("seed", 42, "workload seed")
	faultsOnly := flag.Bool("faults-only", false, "skip throughput measurements")
	flag.Parse()
	if *rounds < 1 {
		log.Fatal("rounds must be positive")
	}
	if err := run(*binary, *out, *rounds, *seed, *faultsOnly); err != nil {
		log.Fatal(err)
	}
}

func run(binary, out string, rounds int, seed uint64, faultsOnly bool) error {
	if err := os.MkdirAll(out, 0755); err != nil {
		return err
	}
	report := struct {
		OS        string        `json:"os"`
		Arch      string        `json:"arch"`
		Go        string        `json:"go"`
		Faults    []faultResult `json:"faults"`
		Benchmark []benchmark   `json:"benchmark"`
	}{OS: runtime.GOOS, Arch: runtime.GOARCH, Go: runtime.Version()}
	for i := range rounds {
		dir := filepath.Join(out, fmt.Sprintf("run-%d", i+1))
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
		result, err := faultRun(binary, dir, seed+uint64(i))
		if err != nil {
			return fmt.Errorf("fault run %d: %w", i+1, err)
		}
		report.Faults = append(report.Faults, result)
		if faultsOnly {
			continue
		}
		for _, size := range []int{1, 3} {
			row, err := bench(binary, size)
			if err != nil {
				return fmt.Errorf("benchmark with %d nodes: %w", size, err)
			}
			report.Benchmark = append(report.Benchmark, row)
		}
	}
	return saveJSON(filepath.Join(out, "results.json"), report)
}

func faultRun(binary, out string, seed uint64) (faultResult, error) {
	result := faultResult{Seed: seed}
	c, err := newCluster(binary, 3)
	if err != nil {
		return result, err
	}
	defer c.close()
	if err := c.startAll(); err != nil {
		return result, err
	}
	leader, err := c.leader(nil)
	if err != nil {
		return result, err
	}
	h := &history{start: time.Now()}
	defer func() {
		if err := saveJSON(filepath.Join(out, "history.json"), h.ops); err != nil {
			log.Print(err)
		}
	}()
	run := func(m *member, op, key, value string) answer {
		return h.execute(m, 0, requestLimit, op, key, value)
	}
	for i := range 12 {
		if reply := run(leader, "put", fmt.Sprintf("ack-%d", i), "kept"); reply.Error != "" {
			return result, errors.New(reply.Error)
		}
	}
	var clients sync.WaitGroup
	started := make(chan struct{})
	for client := range 8 {
		client := client + 1
		clients.Go(func() {
			rng := rand.New(rand.NewPCG(seed, uint64(client)))
			for seq := range 12 {
				key := fmt.Sprintf("race-%d", rng.IntN(10))
				op := []string{"put", "get", "delete"}[rng.IntN(3)]
				if client == 1 && seq == 3 {
					close(started)
				}
				h.execute(leader, client, requestLimit, op, key, fmt.Sprintf("%d/%d", client, seq))
			}
		})
	}
	<-started
	killTime := time.Now()
	leader.stop()
	next, err := c.leader(leader)
	if err == nil {
		if reply := h.execute(next, 9, requestLimit, "put", "after-kill", "ok"); reply.Error != "" {
			err = errors.New(reply.Error)
		}
		result.FailoverMS = ms(time.Since(killTime))
	}
	clients.Wait()
	if err != nil {
		return result, err
	}
	if err := c.start(leader); err != nil {
		return result, err
	}
	next, err = c.rejoin()
	if err != nil {
		return result, err
	}

	partitionTime := time.Now()
	if err := next.isolate(true); err != nil {
		return result, err
	}
	var minority answer
	clients.Go(func() { minority = run(next, "put", "minority", "isolated") })
	majority, err := c.leader(next)
	if err == nil {
		if reply := h.execute(majority, 9, requestLimit, "put", "after-partition", "ok"); reply.Error != "" {
			err = errors.New(reply.Error)
		}
		result.PartitionMS = ms(time.Since(partitionTime))
	}
	clients.Wait()
	if err != nil {
		return result, err
	}
	if minority.Error == "" {
		result.MinorityAck++
		return result, errors.New("isolated leader acknowledged a write")
	}
	if reply := run(majority, "get", "minority", ""); reply.Error != "" || reply.Found {
		return result, fmt.Errorf("read of isolated write: %+v", reply)
	}
	if err := next.isolate(false); err != nil {
		return result, err
	}
	majority, err = c.rejoin()
	if err != nil {
		return result, err
	}
	if reply := run(majority, "get", "minority", ""); reply.Error != "" || reply.Found {
		return result, fmt.Errorf("read after healing: %+v", reply)
	}

	if reply := run(majority, "put", "crash-before-reply", "committed"); reply.Error == "" {
		return result, errors.New("crash injection sent a reply")
	}
	select {
	case <-majority.exited:
		var exit *exec.ExitError
		if !errors.As(majority.waitErr, &exit) || exit.ExitCode() != 86 {
			return result, fmt.Errorf("unexpected exit: %v", majority.waitErr)
		}
	case <-time.After(3 * time.Second):
		return result, errors.New("crash injection did not stop the leader")
	}
	majority.stop()
	replacement, err := c.leader(majority)
	if err != nil {
		return result, err
	}
	reply := run(replacement, "get", "crash-before-reply", "")
	if reply.Error != "" || !reply.Found || reply.Value != "committed" {
		return result, fmt.Errorf("read of committed write: %+v", reply)
	}
	result.CrashBeforeAck = true

	for _, node := range c.nodes {
		node.stop()
	}
	if err := c.startAll(); err != nil {
		return result, err
	}
	recovered, err := c.leader(nil)
	if err != nil {
		return result, err
	}
	for i := range 12 {
		key := fmt.Sprintf("ack-%d", i)
		reply := run(recovered, "get", key, "")
		if reply.Error != "" || !reply.Found || reply.Value != "kept" {
			return result, fmt.Errorf("recovered %s: %+v", key, reply)
		}
		result.Acknowledged++
	}
	if err := checkHistory(out, h.ops); err != nil {
		return result, err
	}
	result.Operations = len(h.ops)
	result.Linearizability = "ok"
	return result, nil
}

func bench(binary string, size int) (benchmark, error) {
	c, err := newCluster(binary, size)
	if err != nil {
		return benchmark{}, err
	}
	defer c.close()
	if err := c.startAll(); err != nil {
		return benchmark{}, err
	}
	leader, err := c.leader(nil)
	if err != nil {
		return benchmark{}, err
	}
	const clients, perClient = 8, 250
	value := strings.Repeat("x", 128)
	for i := range 32 {
		if err := put(leader, fmt.Sprintf("warm-%d", i), value); err != nil {
			return benchmark{}, err
		}
	}
	durations := make([]time.Duration, clients*perClient)
	failures := make(chan error, clients)
	var wg sync.WaitGroup
	start := time.Now()
	for client := range clients {
		wg.Go(func() {
			for seq := range perClient {
				index := client*perClient + seq
				key := fmt.Sprintf("bench-%d", index)
				begin := time.Now()
				if err := put(leader, key, value); err != nil {
					failures <- err
					return
				}
				durations[index] = time.Since(begin)
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(failures)
	for err := range failures {
		return benchmark{}, err
	}
	slices.Sort(durations)
	p99 := durations[int(math.Ceil(float64(len(durations))*.99))-1]
	return benchmark{size, len(durations), float64(len(durations)) / elapsed.Seconds(), ms(p99)}, nil
}

func put(m *member, key, value string) error {
	ctx, cancel := context.WithTimeout(context.Background(), requestLimit)
	defer cancel()
	_, err := m.store.Execute(ctx, &api.Command{Op: "put", Key: key, Value: value})
	return err
}

func ms(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}
