package outbox

import (
	"errors"

	"go.uber.org/zap"
)

type KafkaClient interface {
	Consume()
	Send(message string, healthy bool) error
}
type kafkaClient struct {
	ids    chan string
	logger *zap.Logger
}

func newKafkaClient(logger *zap.Logger) KafkaClient {
	return &kafkaClient{
		ids:    make(chan string, 100),
		logger: logger,
	}
}

func (k *kafkaClient) Send(id string, healthy bool) error {
	if !healthy {
		return errors.New("connection error")
	}
	k.ids <- id
	return nil
}

func (k *kafkaClient) Consume() {
	go func() {
		for id := range k.ids {
			k.logger.Info("Received message from Kafka", zap.String("id", id))
		}
	}()
}
