package main

import (
	"log"
	"sync"
	"net"
)

type Database struct {
	data map[string]string 
	mu sync.RWMutex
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
}