package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// DefaultFlushTimeout is how long Flush waits for Kafka to acknowledge what
// was produced. franz-go retries forever by default, so without a deadline a
// dead broker would hang the reader silently instead of stopping it.
const DefaultFlushTimeout = 30 * time.Second

// Producer publishes messages to one topic, keyed by Message.Key, as JSON.
// It has the methods of source.Sink, so a reader writes to Kafka exactly as
// it writes to a file, and the Checkpointer's rule carries over: the cursor
// is saved only after Flush has every message before it acknowledged.
//
// Write only buffers; franz-go batches and sends in the background. The
// client is idempotent with acks=all (franz-go's defaults), so retries inside
// one run do not duplicate. A restart still sends again whatever came after
// the last saved cursor: delivery is at-least-once, deduplicated downstream
// by key.
//
// A failed delivery is sticky: every later Write and Flush returns it, so the
// cursor can never move past a message that was lost. The exception is a
// message Kafka rejects for itself (too large, invalid): it is dropped and
// logged instead, because a restart would replay it and fail on it forever.
type Producer struct {
	cl           *kgo.Client
	topic        string
	flushTimeout time.Duration

	mu  sync.Mutex
	err error // the first delivery failure
}

// NewProducer connects to brokers and checks that one answers within
// flushTimeout (DefaultFlushTimeout when zero), so a broker that is down at
// startup is an error now rather than at the first Flush.
func NewProducer(brokers []string, topic string, flushTimeout time.Duration) (*Producer, error) {
	if flushTimeout == 0 {
		flushTimeout = DefaultFlushTimeout
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka producer: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	if err := cl.Ping(ctx); err != nil {
		cl.Close()
		return nil, fmt.Errorf("kafka producer: no broker answered at %v: %w", brokers, err)
	}
	return &Producer{cl: cl, topic: topic, flushTimeout: flushTimeout}, nil
}

// Write encodes m and hands it to the client. It blocks only when the
// client's buffer is full, which slows the reader instead of growing memory.
func (p *Producer) Write(m Message) error {
	if err := p.failed(); err != nil {
		return err
	}
	value, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("kafka %s: encode: %w", p.topic, err)
	}
	p.cl.Produce(context.Background(), &kgo.Record{Key: []byte(m.Key()), Value: value}, p.delivered)
	return nil
}

// Flush returns once Kafka has acknowledged everything written so far, or
// fails after the flush timeout.
func (p *Producer) Flush() error {
	ctx, cancel := context.WithTimeout(context.Background(), p.flushTimeout)
	defer cancel()
	if err := p.cl.Flush(ctx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("kafka %s: no ack within %s; is the broker up?", p.topic, p.flushTimeout)
		}
		return fmt.Errorf("kafka %s: flush: %w", p.topic, err)
	}
	return p.failed()
}

// Close flushes and closes the client. Messages still unacknowledged when
// the flush gives up are dropped; the cursor never covered them.
func (p *Producer) Close() error {
	err := p.Flush()
	p.cl.Close()
	return err
}

// delivered is the produce callback; franz-go calls it from its own
// goroutines. franz-go has already retried anything temporary, so err is
// final.
func (p *Producer) delivered(r *kgo.Record, err error) {
	if err == nil {
		producedTotal.WithLabelValues(p.topic).Inc()
		return
	}
	produceErrorsTotal.WithLabelValues(p.topic).Inc()
	if badRecord(err) {
		elog.Warn(elog.MsgPublishErr, elog.Topic, p.topic, elog.Key, string(r.Key),
			"bytes", len(r.Value), elog.Reason, "dropped", elog.Err, err)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err == nil {
		p.err = fmt.Errorf("kafka %s: delivery: %w", p.topic, err)
	}
}

// badRecord reports whether err is about the one record rather than the
// topic or the broker, so dropping the record lets the rest through.
func badRecord(err error) bool {
	return errors.Is(err, kerr.MessageTooLarge) ||
		errors.Is(err, kerr.RecordListTooLarge) ||
		errors.Is(err, kerr.InvalidRecord)
}

func (p *Producer) failed() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}
