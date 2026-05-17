package outbox

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

type status string

const (
	Pending status = "pending"
	Success status = "success"
	Failed  status = "failed"
)

var storageEngineError = errors.New("internal storage engine error: disk i/o timeout")

type UserRepository interface {
	CreateWithOutbox(id string, payload string) error
	CreateWithoutOutbox(id string, payload string) error
	ReadOutbox(idx int) (string, error)
}

type virtualDB struct {
	dbFailureRate    float64
	notificationChan *chan int
	outboxMu         sync.RWMutex
	outboxTable      []Entry
	rowLocks         sync.Map
	userTable        map[string]string
}

func (db *virtualDB) ReadOutbox(idx int) (string, error) {
	if idx >= len(db.outboxTable) {
		return "", errors.New("outbox index out of range")
	}
	db.outboxMu.RLock()
	defer db.outboxMu.RUnlock()

	entry := db.outboxTable[idx]
	return entry.Payload, nil
}

func newVirtualDB(dbFailureRate float64, notificationChan *chan int) *virtualDB {
	return &virtualDB{
		dbFailureRate:    dbFailureRate,
		notificationChan: notificationChan,
		outboxMu:         sync.RWMutex{},
		outboxTable:      make([]Entry, 0),
		rowLocks:         sync.Map{},
		userTable:        make(map[string]string),
	}
}

func (db *virtualDB) writeToUserTableWithError(id string, payload string) error {
	if db.dbFailureRate <= 0 {
		db.userTable[id] = payload
		return nil
	}
	if rand.Float64() < db.dbFailureRate {
		return storageEngineError
	}

	db.userTable[id] = payload
	return nil
}

func (db *virtualDB) CreateWithOutbox(id string, payload string) error {
	db.GetRowLock(id).Lock()
	defer db.GetRowLock(id).Unlock()

	err := db.writeToUserTableWithError(id, payload)
	if err != nil {
		return fmt.Errorf("failed to write to user table: %w", err)
	}

	entry := Entry{
		ID:        len(db.outboxTable),
		Payload:   id,
		Status:    Pending,
		CreatedAt: time.Now(),
	}

	db.outboxMu.Lock()
	defer db.outboxMu.Unlock()

	db.outboxTable = append(db.outboxTable, entry)
	*db.notificationChan <- entry.ID

	return nil
}

func (db *virtualDB) CreateWithoutOutbox(id string, payload string) error {
	err := db.writeToUserTableWithError(id, payload)
	if err != nil {
		return fmt.Errorf("failed to write to user table: %w", err)
	}

	return nil
}

type Entry struct {
	ID        int
	Payload   string
	Status    status
	CreatedAt time.Time
}

func (db *virtualDB) GetRowLock(id string) *sync.Mutex {
	lock, _ := db.rowLocks.LoadOrStore(id, &sync.Mutex{})
	return lock.(*sync.Mutex)
}
