package internal

import (
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
)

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
