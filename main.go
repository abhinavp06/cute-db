package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
)

const (
	opSet byte = 1
	opDel byte = 2
)

type WAL struct {
	file *os.File
	path string
}

func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{file: f, path: path}, nil
}

func (w *WAL) Append(op byte, key, value string) error {
	payload := make([]byte, 0, 1+4+len(key)+4+len(value))
	payload = append(payload, op)
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(key)))
	payload = append(payload, key...)
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(value)))
	payload = append(payload, value...)

	record := make([]byte, 0, 8+len(payload))
	record = binary.BigEndian.AppendUint32(record, uint32(len(payload)))
	record = binary.BigEndian.AppendUint32(record, crc32.ChecksumIEEE(payload))
	record = append(record, payload...)

	if _, err := w.file.Write(record); err != nil {
		return err
	}
	return w.file.Sync()
}

func (w *WAL) Replay(db *Database) error {
	data, err := os.ReadFile(w.path)
	if err != nil {
		return err
	}

	pos := 0
	for pos+8 <= len(data) {
		length := int(binary.BigEndian.Uint32(data[pos:]))
		checksum := binary.BigEndian.Uint32(data[pos+4:])
		start := pos + 8
		end := start + length

		if end > len(data) {
			return w.truncateTail(pos, len(data))
		}

		payload := data[start:end]
		if crc32.ChecksumIEEE(payload) != checksum {
			if end == len(data) {
				return w.truncateTail(pos, len(data))
			}
			return fmt.Errorf("checksum mismatch at offset %d", pos)
		}

		op, key, value, err := decodeRecord(payload)
		if err != nil {
			return fmt.Errorf("bad record at offset %d: %w", pos, err)
		}

		switch op {
		case opSet:
			db.data[key] = value
		case opDel:
			delete(db.data, key)
		default:
			return fmt.Errorf("unknown op %d at offset %d", op, pos)
		}

		pos = end
	}

	if pos < len(data) {
		return w.truncateTail(pos, len(data))
	}
	return nil
}

func (w *WAL) truncateTail(offset, size int) error {
	log.Printf("truncating torn tail: %d bytes at offset %d", size-offset, offset)
	if err := w.file.Truncate(int64(offset)); err != nil {
		return err
	}
	return w.file.Sync()
}

func decodeRecord(payload []byte) (byte, string, string, error) {
	if len(payload) < 1+4 {
		return 0, "", "", errors.New("payload too short")
	}
	op := payload[0]

	keyLen := int(binary.BigEndian.Uint32(payload[1:5]))
	rest := payload[5:]
	if keyLen > len(rest)-4 {
		return 0, "", "", errors.New("key length exceeds payload")
	}
	key := string(rest[:keyLen])
	rest = rest[keyLen:]

	valueLen := int(binary.BigEndian.Uint32(rest[:4]))
	rest = rest[4:]
	if valueLen != len(rest) {
		return 0, "", "", errors.New("value length mismatch")
	}
	return op, key, string(rest), nil
}

type Database struct {
	data map[string]string
	wal  *WAL
	mu   sync.RWMutex
}

func NewDatabase(wal *WAL) *Database {
	return &Database{
		data: make(map[string]string),
		wal:  wal,
	}
}

func (db *Database) Set(key, value string) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if err := db.wal.Append(opSet, key, value); err != nil {
		return err
	}
	db.data[key] = value
	return nil
}

func (db *Database) Get(key string) (string, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	value, ok := db.data[key]
	return value, ok
}

func (db *Database) Del(key string) (bool, error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	if _, ok := db.data[key]; !ok {
		return false, nil
	}
	if err := db.wal.Append(opDel, key, ""); err != nil {
		return false, err
	}
	delete(db.data, key)
	return true, nil
}

type Query struct {
	operation string
	key       string
	value     string
}

type QueryResult struct {
	operation  string
	successful bool
	value      string
	error      string
}

func QueryFormatter(query string) Query {
	parts := strings.SplitN(query, " ", 3)

	switch {
	case len(parts) == 3 && parts[0] == "SET" && parts[1] != "":
		return Query{operation: "SET", key: parts[1], value: parts[2]}
	case len(parts) == 2 && parts[0] == "GET" && parts[1] != "":
		return Query{operation: "GET", key: parts[1]}
	case len(parts) == 2 && parts[0] == "DEL" && parts[1] != "":
		return Query{operation: "DEL", key: parts[1]}
	default:
		return Query{}
	}
}

func QueryHandler(query bytes.Buffer, db *Database) QueryResult {
	fmtQuery := QueryFormatter(strings.TrimRight(query.String(), "\r\n"))
	result := QueryResult{
		operation:  fmtQuery.operation,
		successful: false,
		value:      "",
		error:      "",
	}

	switch fmtQuery.operation {
	case "SET":
		if err := db.Set(fmtQuery.key, fmtQuery.value); err != nil {
			result.error = "write failed"
			return result
		}
		result.successful = true
		return result
	case "GET":
		result.value, result.successful = db.Get(fmtQuery.key)
		return result
	case "DEL":
		deleted, err := db.Del(fmtQuery.key)
		if err != nil {
			result.error = "write failed"
			return result
		}
		result.successful = deleted
		return result
	default:
		result.error = "invalid query"
		return result
	}
}

func formatResponse(res QueryResult) string {
	if res.error != "" {
		return "ERR " + res.error + "\n"
	}

	switch res.operation {
	case "SET":
		return "OK\n"
	case "GET":
		if res.successful {
			return "VALUE " + res.value + "\n"
		}
		return "NOTFOUND\n"
	case "DEL":
		if res.successful {
			return "DELETED\n"
		}
		return "NOTFOUND\n"
	default:
		return "ERR unknown operation\n"
	}
}

func clientHandler(conn net.Conn, db *Database) {
	defer conn.Close()

	buf := make([]byte, 1)
	var query bytes.Buffer

	for {
		n, err := conn.Read(buf)

		if n > 0 {
			query.Write(buf[:n])

			if buf[n-1] == '\n' {
				res := QueryHandler(query, db)
				query.Reset()

				if _, err := conn.Write([]byte(formatResponse(res))); err != nil {
					log.Println("error while writing....", err)
					return
				}
			}
		}

		if err == io.EOF {
			if query.Len() > 0 {
				log.Println("discarding partial command at EOF")
			}
			return
		}
		if err != nil {
			log.Println("error while reading....", err)
			return
		}
	}
}

func main() {
	log.Println("starting cute-db")

	wal, err := OpenWAL("cute-db.log")
	if err != nil {
		log.Fatal("failed to open WAL: ", err)
	}
	db := NewDatabase(wal)

	if err := wal.Replay(db); err != nil {
		log.Fatal("failed to replay WAL: ", err)
	}

	portListener, err := net.Listen("tcp", "127.0.0.1:7000")
	if err != nil {
		log.Fatal("Failed to create listener on 127.0.0.1:7000")
	}

	log.Print("cute-db started")

	for {
		clientConnection, err := portListener.Accept()
		if err != nil {
			log.Println("failed to accept connection from client", err)
			continue
		}

		go clientHandler(clientConnection, db)
	}
}
