package wal

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

const maxRecord = 16 << 20

type Entry struct {
	Term  uint64
	Op    string
	Key   string
	Value string
}

type HardState struct {
	Term  uint64
	Voted string
}

type State struct {
	Hard    HardState
	Entries []Entry
}

type record struct {
	Hard    *HardState
	From    int
	Entries []Entry
}

type Log struct {
	file   *os.File
	length int
	failed error
}

func Open(path string) (*Log, State, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, State{}, err
	}
	state, err := recoverState(f)
	if err != nil {
		f.Close()
		return nil, State{}, err
	}
	return &Log{file: f, length: len(state.Entries)}, state, nil
}

func recoverState(f *os.File) (State, error) {
	var state State
	var offset int64
	for {
		item, size, err := readRecord(f)
		switch {
		case errors.Is(err, io.EOF):
			return state, nil
		case errors.Is(err, io.ErrUnexpectedEOF):
			// A crash may leave an incomplete final frame.
			if err := f.Truncate(offset); err != nil {
				return State{}, err
			}
			if err := f.Sync(); err != nil {
				return State{}, err
			}
			_, err = f.Seek(offset, io.SeekStart)
			return state, err
		case err != nil:
			return State{}, fmt.Errorf("WAL at byte %d: %w", offset, err)
		}
		if item.Hard != nil {
			state.Hard = *item.Hard
		} else {
			if item.From < 0 || item.From > len(state.Entries) {
				return State{}, fmt.Errorf("WAL at byte %d: invalid replacement index %d", offset, item.From)
			}
			state.Entries = append(state.Entries[:item.From], item.Entries...)
		}
		offset += size
	}
}

func readRecord(r io.Reader) (record, int64, error) {
	var header [8]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return record{}, 0, err
	}
	size := binary.LittleEndian.Uint32(header[:4])
	if size == 0 || size > maxRecord {
		return record{}, 0, fmt.Errorf("invalid frame length %d", size)
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return record{}, 0, err
	}
	if crc32.ChecksumIEEE(body) != binary.LittleEndian.Uint32(header[4:]) {
		return record{}, 0, errors.New("checksum mismatch")
	}
	var item record
	err := json.Unmarshal(body, &item)
	return item, int64(size) + int64(len(header)), err
}

func (l *Log) Save(state HardState) error {
	return l.write(record{Hard: &state})
}

// Replace writes a new suffix in a single frame, including removal of the old suffix.
func (l *Log) Replace(from int, entries []Entry) error {
	if from < 0 || from > l.length {
		return fmt.Errorf("invalid replacement index %d for log of length %d", from, l.length)
	}
	if err := l.write(record{From: from, Entries: entries}); err != nil {
		return err
	}
	l.length = from + len(entries)
	return nil
}

func (l *Log) write(item record) error {
	if l.failed != nil {
		return l.failed
	}
	body, err := json.Marshal(item)
	if err != nil {
		return err
	}
	if len(body) > maxRecord {
		return fmt.Errorf("WAL frame is %d bytes, limit is %d", len(body), maxRecord)
	}
	frame := make([]byte, 8, 8+len(body))
	binary.LittleEndian.PutUint32(frame[:4], uint32(len(body)))
	binary.LittleEndian.PutUint32(frame[4:], crc32.ChecksumIEEE(body))
	frame = append(frame, body...)
	if _, err := l.file.Write(frame); err != nil {
		l.failed = err
		return err
	}
	l.failed = l.file.Sync()
	return l.failed
}

func (l *Log) Close() error {
	return l.file.Close()
}
