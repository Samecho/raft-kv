package wal

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestRecoveryTrimsPartialTailAndKeepsReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	log, _, err := Open(path)
	check(t, err)
	hard := HardState{Term: 3, Voted: "b"}
	e1 := Entry{Term: 1, Op: "put", Key: "x", Value: "a"}
	e2 := Entry{Term: 3, Op: "delete", Key: "x"}
	check(t, log.Save(hard))
	check(t, log.Replace(0, []Entry{e1, {Term: 2, Op: "get", Key: "y"}}))
	check(t, log.Replace(1, []Entry{e2}))
	check(t, log.Close())

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
	check(t, err)
	_, err = f.Write([]byte{9, 0, 0, 0, 0, 0, 0, 0, '{'})
	check(t, err)
	check(t, f.Close())

	log, state, err := Open(path)
	check(t, err)
	if want := (State{Hard: hard, Entries: []Entry{e1, e2}}); !reflect.DeepEqual(state, want) {
		t.Fatalf("recovered %+v, want %+v", state, want)
	}
	check(t, log.Replace(2, []Entry{e1}))
	check(t, log.Close())
	log, state, err = Open(path)
	check(t, err)
	defer log.Close()
	if len(state.Entries) != 3 || state.Entries[2] != e1 {
		t.Fatalf("append after recovery: %+v", state)
	}
}

func TestRecoveryRejectsBadChecksum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	log, _, err := Open(path)
	check(t, err)
	check(t, log.Save(HardState{Term: 2}))
	check(t, log.Close())
	f, err := os.OpenFile(path, os.O_WRONLY, 0600)
	check(t, err)
	_, err = f.WriteAt([]byte{'!'}, 8)
	check(t, err)
	check(t, f.Close())
	if _, _, err := Open(path); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("Open: %v", err)
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
