package main

import (
	"log"
	"sync"
)

type Database struct {
	data map[string]string 
	mu sync.RWMutex
}

func (db *Database) Set(key, value string) {}
func (db *Database) Get(key string) (string, bool) {}
func (db *Database) Del(key string) bool {}

func NewDatabase() *Database {
	return &Database{
		data: make(map[string]string),
	}
}

func main() {
	log.Println("starting cute-db")
	db := NewDatabase()
}