package dontforget_test

import (
	"encoding/hex"
	"crypto/rand"
	"context"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"
)

// givenUniqueTopic creates a topic of its own for the test, and returns its name.
func givenUniqueTopic(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 4)
	_, err := rand.Read(raw)
	require.NoError(t, err)
	topic := topicBase + "-" + hex.EncodeToString(raw)
	admin, err := sarama.NewClusterAdmin(brokers, sarama.NewConfig())
	require.NoError(t, err)
	defer admin.Close()
	require.NoError(t, admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false))
	return topic
}

// produce writes one message, with value as its bytes, and waits for the broker to acknowledge it.
func produce(t *testing.T, topic string, value []byte) {
	t.Helper()
	cfg := sarama.NewConfig()
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Return.Successes = true
	producer, err := sarama.NewSyncProducer(brokers, cfg)
	require.NoError(t, err)
	defer producer.Close()
	_, _, err = producer.SendMessage(&sarama.ProducerMessage{Topic: topic, Value: sarama.ByteEncoder(value)})
	require.NoError(t, err)
}

var _ = context.Background
var _ = time.Second
