package bus

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// ReadSince calls fn for every message of topic published at or after since,
// up to the end of the topic as it was when ReadSince started. It joins no
// group and commits nothing: a tool run by hand, such as embercast eval,
// moves no one's offsets.
func ReadSince(ctx context.Context, brokers []string, topic string, since time.Time, timeout time.Duration, fn func(Record) error) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AfterMilli(since.UnixMilli())))
	if err != nil {
		return fmt.Errorf("kafka reader: %w", err)
	}
	defer cl.Close()

	adm := kadm.NewClient(cl)
	lctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	starts, err := adm.ListOffsetsAfterMilli(lctx, since.UnixMilli(), topic)
	if err != nil {
		return fmt.Errorf("kafka reader %s: %w", topic, err)
	}
	ends, err := adm.ListEndOffsets(lctx, topic)
	if err != nil {
		return fmt.Errorf("kafka reader %s: %w", topic, err)
	}
	left := map[int32]int64{} // partition → end offset still to reach
	ends.Each(func(o kadm.ListedOffset) {
		if s, ok := starts.Lookup(topic, o.Partition); ok && s.Offset < o.Offset {
			left[o.Partition] = o.Offset
		}
	})

	for len(left) > 0 {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		for _, fe := range fs.Errors() {
			return fmt.Errorf("kafka reader %s partition %d: %w", fe.Topic, fe.Partition, fe.Err)
		}
		var ferr error
		fs.EachRecord(func(r *kgo.Record) {
			end, ok := left[r.Partition]
			if !ok || ferr != nil || r.Offset >= end {
				return
			}
			ferr = fn(Record{Partition: r.Partition, Offset: r.Offset, Time: r.Timestamp, Value: r.Value})
			if r.Offset+1 >= end {
				delete(left, r.Partition)
			}
		})
		if ferr != nil {
			return ferr
		}
	}
	return nil
}
