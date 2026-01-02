package internal

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)

	if err != nil {
		return nil, err
	}

	w := &WAL{
		file: f,
		enc:  json.NewEncoder(f),
	}
	w.cond = sync.NewCond(&w.mu)
	return w, nil
}

func (w *WAL) Append(rec WALRecord) error {
	w.mu.Lock()

	// encode the record
	if err := w.enc.Encode(rec); err != nil {
		w.mu.Unlock()
		return err
	}

	// if someone is already syncing, wait for their sync to complete -> our write is already in the buffer, their sync covers us
	for w.syncing {
		w.cond.Wait()
		w.mu.Unlock()
		return nil
	}

	// mark wer're syncing
	w.syncing = true
	w.mu.Unlock()

	// sync without holding lock - avoid context deadline exceeded
	err := w.file.Sync()

	w.mu.Lock()
	w.syncing = false
	w.cond.Broadcast() // wake up waiters
	w.mu.Unlock()

	return err
}

func (kv *KV) TruncateWAL() error {
	records, err := os.ReadFile(filepath.Join(kv.Path, "wal.jsonl"))
	if err != nil {
		return err
	}

	// find last checkpoint
	walRecords := strings.Split(string(records), "\n")
	lastCheckpoint := -1

	for i, record := range walRecords {
		if len(record) == 0 {
			continue
		}

		var entry WALRecord
		json.Unmarshal([]byte(record), &entry)
		if entry.Operation == "checkpoint" {
			lastCheckpoint = i
		}
	}

	// keep only entries after checkpoint
	if lastCheckpoint >= 0 && lastCheckpoint < len(walRecords)-1 {
		newRecords := walRecords[lastCheckpoint+1:]
		return os.WriteFile(filepath.Join(kv.Path, "wal.jsonl"), []byte(strings.Join(newRecords, "\n")), 0644)
	}

	return nil
}

func (kv *KV) TakeSnapshot() error {
	// save latest map to disk
	kv.SaveToDisk()

	record := WALRecord{Operation: "checkpoint", TimeStamp: time.Now().Unix()}
	wal, err := os.OpenFile(filepath.Join(kv.Path, "wal.jsonl"), os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer wal.Close()

	line, _ := json.Marshal(record)
	wal.Write([]byte(line))
	wal.Write([]byte("\n"))

	// flush wal
	wal.Sync()

	// truncate wal
	kv.TruncateWAL()

	return nil
}
