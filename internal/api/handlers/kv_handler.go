package handlers

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
)

type KV struct {
	KVStore map[string]string
	Path    string
	mu      sync.RWMutex
	WAL     *WAL
}

type WALRecord struct {
	Operation string `json:"operation"`
	Key       string `json:"key,omitempty"`
	Value     string `json:"value,omitempty"`
	TimeStamp int64  `json:"timestamp"`
}

type WAL struct {
	mu       sync.RWMutex
	file     *os.File
	enc      *json.Encoder
	lastSync time.Time
	syncing  bool
	cond     *sync.Cond
}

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

func (kv *KV) LoadFromDisk() error {
	// read contents of disk data
	file, err := os.ReadFile(filepath.Join(kv.Path, "data.json"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	if err == nil {
		kv.mu.Lock()
		defer kv.mu.Unlock()
		json.Unmarshal(file, &kv.KVStore)
	}

	// recovery from wal
	wal, err := os.OpenFile(filepath.Join(kv.Path, "wal.jsonl"), os.O_RDONLY, 0664)
	if err != nil {
		return err
	}
	defer wal.Close()

	scanner := bufio.NewScanner(wal)
	for scanner.Scan() {
		var record WALRecord
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			fmt.Println("skipping invalid wal line: ", string(scanner.Bytes()))
			continue
		}

		switch record.Operation {
		case "put":
			kv.KVStore[record.Key] = record.Value
		case "delete":
			delete(kv.KVStore, record.Key)
		case "clear":
			clear(kv.KVStore)
		case "checkpoint":
			// kv.TruncateWAL()
			continue
		}
	}
	return nil

}

func (kv *KV) SaveToDisk() error {
	tmp := kv.Path + ".tmp"

	kv.mu.RLock()
	data, err := json.Marshal(kv.KVStore)
	kv.mu.RUnlock()
	if err != nil {
		log.Fatal(err)
		return err
	}
	err = os.WriteFile(tmp, data, 0666)
	if err != nil {
		log.Fatal(err)
		return err
	}

	return os.Rename(tmp, filepath.Join(kv.Path, "data.json"))

}

func (kv *KV) PutKVHandler(w http.ResponseWriter, r *http.Request) {
	if kv.WAL == nil {
		log.Println("kv.WAL IS NIL")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	key := strings.TrimSpace(chi.URLParam(r, "key"))
	if key == "" {
		http.Error(w, "key cannot be empty", http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}

	value := string(body)
	if value == "" {
		http.Error(w, "value cannot be empty", http.StatusBadRequest)
		return
	}

	// WAL
	rec := WALRecord{
		Operation: "put",
		Key:       key,
		Value:     value,
		TimeStamp: time.Now().Unix(),
	}

	if err := kv.WAL.Append(rec); err != nil {
		http.Error(w, "failed to write wal", http.StatusInternalServerError)
		return
	}

	// add/update the kv store in memory
	kv.mu.Lock()
	kv.KVStore[key] = value
	w.WriteHeader(http.StatusOK)
	kv.mu.Unlock()

}

func (kv *KV) GetKVHandler(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(chi.URLParam(r, "key"))
	if key == "" {
		http.Error(w, "key cannot be empty", http.StatusNotFound)
		return
	}

	kv.mu.RLock()
	value, ok := kv.KVStore[key]
	kv.mu.RUnlock()

	if !ok {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Write([]byte(value))
}

func (kv *KV) DeleteKVHandler(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(chi.URLParam(r, "key"))
	if key == "" {
		http.Error(w, "key cannot be empty", http.StatusBadRequest)
		return
	}
	rec := WALRecord{
		Operation: "delete",
		Key:       key,
		TimeStamp: time.Now().Unix(),
	}

	if err := kv.WAL.Append(rec); err != nil {
		http.Error(w, "failed to write wal", http.StatusInternalServerError)
		return
	}
	kv.mu.Lock()
	delete(kv.KVStore, key)
	kv.mu.Unlock()

	w.WriteHeader(http.StatusOK)
}
func (kv *KV) ClearKVHandler(w http.ResponseWriter, r *http.Request) {
	rec := WALRecord{
		Operation: "clear",
		TimeStamp: time.Now().Unix(),
	}

	if err := kv.WAL.Append(rec); err != nil {
		http.Error(w, "failed to write wal", http.StatusInternalServerError)
		return
	}
	clear(kv.KVStore)
	w.WriteHeader(http.StatusOK)
}
