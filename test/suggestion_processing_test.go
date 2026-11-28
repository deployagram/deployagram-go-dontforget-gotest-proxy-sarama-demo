package dontforget_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/deployagram/deployagram-go-dontforget-gotest-proxy-sarama-demo/dontforget"
	"github.com/deployagram/deployagram-go-dontforget-gotest-proxy-sarama-demo/internal/registry"
	"github.com/IBM/sarama"
	"github.com/deployagram/deployagram-go/core"
	"github.com/deployagram/deployagram-go/gotest"
	kafkasarama "github.com/deployagram/deployagram-go/kafka-sarama"
	"github.com/stretchr/testify/require"
)

func TestSuggestionProcessing(t *testing.T) {
	t.Run("messageIsProcessed", func(t *testing.T) {
		emailer := startEmailerDouble(t)
		_ = gotest.Setup(t, gotest.Config{Name: "SuggestionProcessingTest", ProxyConfig: core.Route("DontForget", "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer", "Emailer/email", fmt.Sprintf("http://host.docker.internal:%d%s", emailer.Port(), dontforget.EmailPath))})
		topic := givenUniqueTopic(t)
		givenApplicationIsRunning(t, topic, gotest.Environment().ProxyURL)

		whenMessageArrivesOnKafka(t, topic)

		thenEmailerIsCalledWithTheSuggestion(t, emailer)
	})
}

func givenApplicationIsRunning(t *testing.T, topic, emailerURL string) {
	t.Helper()
	app, err := dontforget.Start(context.Background(), dontforget.Config{
		Brokers:  brokers,
		Topic:    topic,
		Group:    consumerGroup,
		Registry: schemaRegistry(),
		Mailer:   dontforget.NewEmailerClient(emailerURL),
		WrapHandler: func(h sarama.ConsumerGroupHandler) sarama.ConsumerGroupHandler {
			return kafkasarama.NewHandler(h, gotest.Environment().Logger, "DontForget")
		},
	})
	require.NoError(t, err)
	t.Cleanup(app.Stop)
}

func whenMessageArrivesOnKafka(t *testing.T, topic string) {
	t.Helper()
	schemaID := schemaIDFor(t, topic)
	value, err := schemaRegistry().Encode(context.Background(), schemaID, sampleSuggestion)
	require.NoError(t, err)
	produce(t, topic, value)
}

func thenEmailerIsCalledWithTheSuggestion(t *testing.T, emailer *emailerDouble) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, email := range emailer.Received() {
			if email == expectedEmail {
				return true
			}
		}
		return false
	}, 20*time.Second, 100*time.Millisecond, fmt.Sprintf("the Emailer was not called for the suggestion"))
}

// schemaIDFor registers the suggestion schema under the topic's value subject and returns its id.
func schemaIDFor(t *testing.T, topic string) int {
	t.Helper()
	schema, err := readSchema()
	require.NoError(t, err)
	id, err := schemaRegistry().Register(context.Background(), topic+"-value", schema)
	require.NoError(t, err)
	return id
}

var _ = registry.New
