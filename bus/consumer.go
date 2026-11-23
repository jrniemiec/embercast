package bus

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Record is one consumed message, with where it came from. Value is the
// JSON of the topic's message type; the consumer decodes it.
type Record struct {
	Partition int32
	Offset    int64
	Time      time.Time // the Kafka record time: when the producer published it
	Value     []byte

	rec *kgo.Record // for Commit
}

// Consumer reads one topic as a member of a consumer group, and commits
// only when told to: nothing is marked done until the caller has made it
// durable, so a crash re-reads instead of skipping.
//
// Rebalances happen only between Poll and Done, never while the caller is
// processing a poll (franz-go's BlockRebalanceOnPoll). revoked is called
// with the partitions this member loses, before another member can start on
// them; work not yet committed for them must be dropped, since the new owner
// redoes it from the last commit.
type Consumer struct {
	cl    *kgo.Client
	topic string

	consumed, pollErrors prometheus.Counter
	lagGauge             prometheus.Gauge

	mu  sync.Mutex
	lag map[int32]int64 // partition → high watermark minus the next offset to poll
}

// NewConsumer joins group on topic and checks that a broker answers within
// timeout. A group with no commits yet starts at the oldest message still in
// the topic, or with latest at the newest: franz-go's default would start a
// minute before the end, which is neither. Once the group has committed,
// latest makes no difference.
func NewConsumer(brokers []string, group, topic string, latest bool, timeout time.Duration, revoked func(partitions []int32)) (*Consumer, error) {
	reset := kgo.NewOffset().AtStart()
	if latest {
		reset = kgo.NewOffset().AtEnd()
	}
	return newConsumer(brokers, group, topic, reset, timeout, revoked)
}

// NewConsumerSince is NewConsumer starting from the first message published
// at or after since, by Kafka record time. For a group that never commits,
// every start reads from there: work cluster uses it to rebuild its state by
// replay. A group that commits starts there only until its first commit
// (work embed -since).
func NewConsumerSince(brokers []string, group, topic string, since time.Time, timeout time.Duration) (*Consumer, error) {
	return newConsumer(brokers, group, topic, kgo.NewOffset().AfterMilli(since.UnixMilli()), timeout, func([]int32) {})
}

func newConsumer(brokers []string, group, topic string, reset kgo.Offset, timeout time.Duration, revoked func(partitions []int32)) (*Consumer, error) {
	c := &Consumer{topic: topic, lag: map[int32]int64{},
		consumed:   consumedTotal.WithLabelValues(topic, group),
		pollErrors: pollErrorsTotal.WithLabelValues(topic, group),
		lagGauge:   consumerLag.WithLabelValues(topic, group)}
	lost := func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
		if ps := m[topic]; len(ps) > 0 {
			c.forget(ps)
			revoked(ps)
		}
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(reset),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsRevoked(lost),
		kgo.OnPartitionsLost(lost),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka consumer: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := cl.Ping(ctx); err != nil {
		cl.Close()
		return nil, fmt.Errorf("kafka consumer: no broker answered at %v: %w", brokers, err)
	}
	c.cl = cl
	return c, nil
}

// Poll returns the next records, waiting at most wait for some to arrive, so
// the caller gets control back regularly even when the topic is quiet.
// Records come in offset order within each partition. err reports fetch
// errors, which franz-go keeps retrying: log them and keep polling. Call
// Done after processing every Poll, error or not.
func (c *Consumer) Poll(ctx context.Context, wait time.Duration) (recs []Record, err error) {
	pctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	fs := c.cl.PollFetches(pctx)
	fs.EachRecord(func(r *kgo.Record) {
		recs = append(recs, Record{Partition: r.Partition, Offset: r.Offset, Time: r.Timestamp, Value: r.Value, rec: r})
	})
	c.consumed.Add(float64(len(recs)))
	c.measureLag(fs)
	for _, fe := range fs.Errors() {
		if errors.Is(fe.Err, context.DeadlineExceeded) || errors.Is(fe.Err, context.Canceled) ||
			errors.Is(fe.Err, kgo.ErrClientClosed) {
			continue
		}
		c.pollErrors.Inc()
		return recs, fmt.Errorf("kafka %s partition %d: %w", fe.Topic, fe.Partition, fe.Err)
	}
	return recs, nil
}

// measureLag updates the lag of each partition fs brought records for: the
// high watermark (the next offset Kafka will write) minus the next offset to
// poll. A partition with nothing new keeps its last value, which was 0 once
// it caught up.
func (c *Consumer) measureLag(fs kgo.Fetches) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fs.EachPartition(func(p kgo.FetchTopicPartition) {
		if n := len(p.Records); n > 0 {
			c.lag[p.Partition] = max(p.HighWatermark-(p.Records[n-1].Offset+1), 0)
		}
	})
	c.setLag()
}

// forget drops partitions this member lost, so their lag is no longer
// counted here.
func (c *Consumer) forget(ps []int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range ps {
		delete(c.lag, p)
	}
	c.setLag()
}

// setLag sets the gauge to the summed lag. Call it with c.mu held.
func (c *Consumer) setLag() {
	var sum int64
	for _, l := range c.lag {
		sum += l
	}
	c.lagGauge.Set(float64(sum))
}

// Done lets a pending rebalance run. Until it is called, revoked cannot be.
func (c *Consumer) Done() { c.cl.AllowRebalance() }

// Commit marks r and everything before it in its partition as done: a
// restart, or another member, resumes after it. Commit in offset order.
func (c *Consumer) Commit(ctx context.Context, r Record) error {
	if err := c.cl.CommitRecords(ctx, r.rec); err != nil {
		return fmt.Errorf("kafka %s: commit partition %d offset %d: %w", c.topic, r.Partition, r.Offset, err)
	}
	return nil
}

// Close leaves the group and closes the client. Commit first: whatever is
// not committed is read again.
func (c *Consumer) Close() { c.cl.Close() }
