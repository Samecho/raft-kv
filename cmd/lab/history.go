package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Samecho/raft-kv/api"
	"github.com/anishathalye/porcupine"
)

type operation struct {
	Client int    `json:"client"`
	Node   string `json:"node"`
	Op     string `json:"op"`
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Call   int64  `json:"call_ns"`
	Return int64  `json:"return_ns"`
	Result answer `json:"result"`
}

type answer struct {
	Value string `json:"value,omitempty"`
	Found bool   `json:"found"`
	Error string `json:"error,omitempty"`
}

type history struct {
	mu    sync.Mutex
	start time.Time
	ops   []operation
}

func (h *history) execute(m *member, client int, limit time.Duration, op, key, value string) answer {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	call := time.Since(h.start).Nanoseconds()
	result, err := m.store.Execute(ctx, &api.Command{Op: op, Key: key, Value: value})
	end := time.Since(h.start).Nanoseconds()
	var reply answer
	if err != nil {
		reply.Error = err.Error()
	} else {
		reply = answer{Value: result.Value, Found: result.Found}
	}
	h.mu.Lock()
	h.ops = append(h.ops, operation{client, m.id, op, key, value, call, end, reply})
	h.mu.Unlock()
	return reply
}

type cell struct {
	Value string
	Found bool
}

func kvModel() porcupine.Model {
	return (&porcupine.NondeterministicModel{
		Partition: func(ops []porcupine.Operation) [][]porcupine.Operation {
			byKey := make(map[string][]porcupine.Operation)
			for _, op := range ops {
				key := op.Input.(operation).Key
				byKey[key] = append(byKey[key], op)
			}
			parts := make([][]porcupine.Operation, 0, len(byKey))
			for _, ops := range byKey {
				parts = append(parts, ops)
			}
			return parts
		},
		Init: func() []any { return []any{cell{}} },
		Step: func(state, input, output any) []any {
			before := state.(cell)
			op := input.(operation)
			reply := output.(answer)
			switch op.Op {
			case "get":
				if reply.Error != "" || (cell{reply.Value, reply.Found}) == before {
					return []any{before}
				}
			case "put", "delete":
				var after cell
				if op.Op == "put" {
					after = cell{op.Value, true}
				}
				if reply.Error != "" {
					return []any{before, after}
				}
				return []any{after}
			}
			return nil
		},
		DescribeOperation: func(input, output any) string {
			op := input.(operation)
			reply := output.(answer)
			if reply.Error != "" {
				return fmt.Sprintf("%s %s on %s → unknown", op.Op, op.Key, op.Node)
			}
			return fmt.Sprintf("%s %s %q on %s → %q (found=%t)", op.Op, op.Key, op.Value, op.Node, reply.Value, reply.Found)
		},
	}).ToModel()
}

func checkHistory(out string, history []operation) error {
	if err := saveJSON(filepath.Join(out, "history.json"), history); err != nil {
		return err
	}
	var end int64
	for _, op := range history {
		end = max(end, op.Return)
	}
	ops := make([]porcupine.Operation, 0, len(history))
	for _, op := range history {
		returnAt := op.Return
		if op.Result.Error != "" {
			// The transport can give up while a proposal is still eligible to commit.
			returnAt = end + 1
		}
		ops = append(ops, porcupine.Operation{
			ClientId: op.Client, Input: op, Call: op.Call, Output: op.Result, Return: returnAt,
		})
	}
	model := kvModel()
	status, info := porcupine.CheckOperationsVerbose(model, ops, 10*time.Second)
	f, err := os.Create(filepath.Join(out, "history.html"))
	if err != nil {
		return err
	}
	defer f.Close()
	if err := porcupine.Visualize(model, info, f); err != nil {
		return err
	}
	if status != porcupine.Ok {
		return fmt.Errorf("Porcupine: %s", status)
	}
	return nil
}

func saveJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0644)
}
