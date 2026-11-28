package dontforget

import (
	"context"
	"fmt"
	"log"

	"github.com/IBM/sarama"
	"github.com/deployagram/deployagram-go-dontforget-gotest-proxy-sarama-demo/internal/registry"
)

// Config says where the application reads from and where it sends emails.
type Config struct {
	Brokers  []string
	Topic    string
	Group    string
	Registry *registry.Client
	Mailer   EmailSender
	// WrapHandler, when set, wraps the consumer group handler. A test uses it to add Deployagram's handler.
	WrapHandler func(sarama.ConsumerGroupHandler) sarama.ConsumerGroupHandler
}

// App is a running consumer group member.
type App struct {
	group  sarama.ConsumerGroup
	cancel context.CancelFunc
	done   chan struct{}
}

// Start joins the consumer group and reads the topic from its first message, so no message is missed.
func Start(ctx context.Context, cfg Config) (*App, error) {
	scfg := sarama.NewConfig()
	scfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	group, err := sarama.NewConsumerGroup(cfg.Brokers, cfg.Group, scfg)
	if err != nil {
		return nil, err
	}
	var handler sarama.ConsumerGroupHandler = &messageHandler{cfg: cfg}
	if cfg.WrapHandler != nil {
		handler = cfg.WrapHandler(handler)
	}
	loopCtx, cancel := context.WithCancel(ctx)
	app := &App{group: group, cancel: cancel, done: make(chan struct{})}
	go app.run(loopCtx, cfg.Topic, handler)
	return app, nil
}

// Stop leaves the group and waits for the loop to end.
func (a *App) Stop() {
	a.cancel()
	_ = a.group.Close()
	<-a.done
}

func (a *App) run(ctx context.Context, topic string, handler sarama.ConsumerGroupHandler) {
	defer close(a.done)
	for ctx.Err() == nil {
		if err := a.group.Consume(ctx, []string{topic}, handler); err != nil && ctx.Err() == nil {
			log.Printf("dontforget: consume failed: %v", err)
		}
	}
}

// messageHandler is the application's sarama.ConsumerGroupHandler.
type messageHandler struct {
	cfg Config
}

func (h *messageHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *messageHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim handles each message of the claim, and marks it done.
func (h *messageHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		if err := h.handle(session.Context(), message); err != nil {
			log.Printf("dontforget: could not process the message at offset %d: %v", message.Offset, err)
		}
		session.MarkMessage(message, "")
	}
	return nil
}

// handle decodes one message and emails the suggestion.
func (h *messageHandler) handle(ctx context.Context, message *sarama.ConsumerMessage) error {
	if message.Value == nil {
		return nil
	}
	var suggestion SuggestionMessage
	if err := h.cfg.Registry.Decode(ctx, message.Value, &suggestion); err != nil {
		return fmt.Errorf("decode: %w", err)
	}
	return h.cfg.Mailer.SendEmail(ctx, EmailFor(suggestion))
}
