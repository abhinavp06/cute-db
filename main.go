package main

import (
	"bytes"
	"io"
	"log"
	"net"
	"strings"
	"sync"
)

type Database struct {
	data map[string]string
	mu   sync.RWMutex
}

func NewDatabase() *Database {
	return &Database{
		data: make(map[string]string),
	}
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
		db.Set(fmtQuery.key, fmtQuery.value)
		result.successful = true
		return result
	case "GET":
		result.value, result.successful = db.Get(fmtQuery.key)
		return result
	case "DEL":
		result.successful = db.Del(fmtQuery.key)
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
	db := NewDatabase()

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
