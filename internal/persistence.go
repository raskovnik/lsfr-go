package internal

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
)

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
