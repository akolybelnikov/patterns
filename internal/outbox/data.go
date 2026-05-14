package outbox

import (
	"sync"
	"time"
)

type VirtualDB struct {
	sync.Mutex
	Data   map[string]string
	Outbox []Entry
}

type Entry struct {
	ID        int
	Payload   string
	Status    string
	CreatedAt time.Time
}
