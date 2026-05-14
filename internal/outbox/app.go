package outbox

import (
	"sync"

	"go.uber.org/zap"
)

type App struct {
	logger        *zap.Logger
	mu            sync.Mutex
	db            *VirtualDB
	KafkaMessages []string
	OutboxEnabled bool
	KafkaHealthy  bool
	NumPods       int8
}

func New(logger *zap.Logger, numPods int8) *App {
	return &App{
		logger: logger,
		mu:     sync.Mutex{},
		db: &VirtualDB{
			Mutex:  sync.Mutex{},
			Data:   make(map[string]string),
			Outbox: make([]Entry, 0),
		},
		KafkaMessages: []string{},
		OutboxEnabled: false,
		KafkaHealthy:  true,
		NumPods:       numPods,
	}
}

func (a *App) Run() error {
	a.logger.Info("Outbox app is running", zap.Int8("N of pods", a.NumPods))
	return nil
}

func (a *App) Toggle(toggle bool) {
	a.OutboxEnabled = toggle
}
