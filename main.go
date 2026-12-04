package main

import (
	"bytes"
	"io"
	"log"
	"net"
	"sync"
	"strings"
)

type Database struct {
	data map[string]string
	mu   sync.RWMutex
}

type Query struct {
	operation string
	key       string
	value     string
}

func (db *Database) Set(key, value string) {
	db.mu.Lock()
	defer db.mu.Unlock()

	db.data[key] = value
}

func (db *Database) Get(key string) (string, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	value, ok := db.data[key]
	return value, ok
}

func (db *Database) Del(key string) bool {
	db.mu.Lock()
	defer db.mu.Unlock()

	_, ok := db.data[key]
	if ok {
		delete(db.data, key)
	}
	return ok
}

func QueryFormatter(query string) Query {
	result := Query{operation: "", key: "", value: ""}

	return result
}

func QueryHandler(query bytes.Buffer, db *Database) {
	fmtQuery := QueryFormatter(query.String())

	switch fmtQuery.operation {
	case "SET":
		return db.Set(fmtQuery.key, fmtQuery.value)
	case "GET":
		return db.Get(fmtQuery.key)
	case "DEL":
		return db.Del(fmtQuery.key)
	default:
		log.Println("invalid query")
		return
	}
}

func NewDatabase() *Database {
	return &Database{
		data: make(map[string]string),
	}
}

func main() {
	log.Println("starting cute-db")
	db := NewDatabase()

	portListener, err := net.Listen("tcp", "127.0.0.1:8080")
	if err != nil {
		log.Fatal("Failed to create listener on 127.0.0.1:8080")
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

func clientHandler(conn net.Conn, db *Database) {
	defer conn.Close()

	buf := make([]byte, 1)
	var query bytes.Buffer

	for {
		n, err := conn.Read(buf)
		if err != nil && err != io.EOF {
			log.Println("error while reading....", err)
			return
		}

		query.Write(buf[:n])

		if buf[0] == '\n' {
			res, err := QueryHandler(query, db)
			query.Reset()
		}
	}
}
