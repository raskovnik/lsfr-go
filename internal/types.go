package internal

import (
	"encoding/json"
	"os"
	"sync"
	"time"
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
