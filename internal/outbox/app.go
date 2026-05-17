package outbox

import (
	"container/list"
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"time"

	"go.uber.org/zap"
)

type message struct {
	SenderID string
	Payload  string
}

type App struct {
	kafka                KafkaClient
	kafkaHealthy         bool
	kafkaHealthyInterval int64
	logger               *zap.Logger
	numPods              int
	outboxChan           chan int
	outboxEnabled        bool
	receiveChan          chan []byte
	retryMu              sync.Mutex
	retryQueue           *list.List
	userRepo             UserRepository
}

func New(logger *zap.Logger, numPods int, enabled bool, healthy int64, failure float32) *App {
	outboxChan := make(chan int, numPods*100)
	return &App{
		kafka:                newKafkaClient(logger),
		kafkaHealthy:         true,
		kafkaHealthyInterval: healthy,
		logger:               logger,
		numPods:              numPods,
		outboxChan:           outboxChan,
		outboxEnabled:        enabled,
		receiveChan:          make(chan []byte, 100*numPods),
		retryMu:              sync.Mutex{},
		retryQueue:           list.New(),
		userRepo:             newVirtualDB(failure, outboxChan),
	}
}

func (a *App) Run() error {
	a.logger.Info("Outbox app is running", zap.Int("N of pods", a.numPods))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a.receive()
	a.kafka.Consume()
	if a.outboxEnabled {
		a.readOutbox()
		a.startRetryWorker(ctx)
	}
	a.startSendWorker(ctx, 500*time.Millisecond)
	a.startChaosEngine(ctx, time.Duration(a.kafkaHealthyInterval)*time.Second, 5*time.Second)
	<-ctx.Done()

	return nil
}

func (a *App) startSendWorker(ctx context.Context, frequency time.Duration) {
	counter := 0
	ticker := time.NewTicker(frequency)
	go func() {
		for {
			select {
			case <-ticker.C:
				msg := message{
					SenderID: strconv.Itoa(counter),
					Payload:  "message-" + strconv.Itoa(counter),
				}
				counter++
				msgBytes, err := json.Marshal(msg)
				if err != nil {
					a.logger.Error("Failed to marshal message", zap.Error(err))
					continue
				}
				a.receiveChan <- msgBytes
			case <-ctx.Done():
				return
			}
		}
	}()
}

func (a *App) receive() {
	for range a.numPods {
		go func() {
			for msg := range a.receiveChan {
				var m message
				err := json.Unmarshal(msg, &m)
				if err != nil {
					a.logger.Error("Failed to unmarshal message", zap.Error(err))
					continue
				}
				if a.outboxEnabled {
					err2 := a.userRepo.CreateWithOutbox(m.SenderID, m.Payload)
					if err2 != nil {
						a.logger.Error("Failed to create user", zap.Error(err2))
						continue
					}
				} else {
					err2 := a.userRepo.CreateWithoutOutbox(m.SenderID, m.Payload)
					if err2 != nil {
						a.logger.Error("Failed to create user", zap.Error(err2))
						continue
					}
					err3 := a.kafka.Send(m.Payload, a.kafkaHealthy)
					if err3 != nil {
						a.logger.Error("Failed to send message to Kafka", zap.Error(err3))
						continue
					}
				}
			}
		}()
	}
}

func (a *App) readOutbox() {
	go func() {
		for id := range a.outboxChan {
			payload, err := a.userRepo.ReadOutbox(id)
			if err != nil {
				a.logger.Error("Failed to read from outbox", zap.Error(err))
				continue
			}
			err2 := a.kafka.Send(payload, a.kafkaHealthy)
			if err2 != nil {
				a.logger.Error("Failed to send message to Kafka", zap.Error(err2))
				a.retryMu.Lock()
				a.retryQueue.PushBack(payload)
				a.retryMu.Unlock()
			}
		}
	}()
}

func (a *App) processRetryQueue() {
	a.retryMu.Lock()
	defer a.retryMu.Unlock()

	for i := 0; i < a.retryQueue.Len(); i++ {
		el := a.retryQueue.Front()
		if el == nil {
			break
		}
		id := el.Value.(string)
		err := a.kafka.Send(id, a.kafkaHealthy)
		if err != nil {
			a.logger.Error("Retry send to Kafka failed", zap.Error(err))
		} else {
			a.retryQueue.Remove(el)
		}
	}
}

func (a *App) startRetryWorker(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				a.processRetryQueue()
			case <-ctx.Done():
				return
			}
		}
	}()
}
func (a *App) startChaosEngine(ctx context.Context, interval time.Duration, duration time.Duration) {
	a.logger.Info("Chaos engine starting", zap.Duration("interval", interval))
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				a.kafkaHealthy = false
				a.logger.Info("Chaos engine toggled Kafka health", zap.Bool("Kafka healthy", a.kafkaHealthy))
				time.Sleep(duration)
				a.kafkaHealthy = true
				a.logger.Info("Chaos engine toggled Kafka health", zap.Bool("Kafka healthy", a.kafkaHealthy))
			case <-ctx.Done():
				return
			}
		}
	}()
}
