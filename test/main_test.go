package dontforget_test

import (
	"context"
	"os"
	"testing"

	"github.com/deployagram/deployagram-go-dontforget-gotest-proxy-sarama-demo/internal/registry"
	"github.com/deployagram/deployagram-go/environment"
	"github.com/deployagram/deployagram-go/gotest"
	kafkastack "github.com/deployagram/deployagram-go/kafka-stack"
)

// brokers and registryURL point at the Kafka stack that the run started.
var (
	brokers     []string
	registryURL string
)

// TestMain starts the Collector and Proxy, then the Kafka broker and Schema Registry, and points the Collector at them.
func TestMain(m *testing.M) {
	os.Exit(gotest.MainWith(m, kafkastack.EnvironmentOptions(), startKafka))
}

// startKafka runs the Kafka stack's start-up for the run, then records where the broker and registry are.
func startKafka(ctx context.Context, env *environment.Environment) (func(), error) {
	stop, err := kafkastack.BeforeRun(ctx, env)
	if err != nil {
		return nil, err
	}
	brokers = []string{kafkastack.Current().Bootstrap}
	registryURL = kafkastack.Current().RegistryURL
	return stop, nil
}

func schemaRegistry() *registry.Client {
	return registry.New(registryURL)
}
