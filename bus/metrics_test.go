package bus

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestConsumerLag(t *testing.T) {
	c := &Consumer{topic: "t", lag: map[int32]int64{}, lagGauge: consumerLag.WithLabelValues("t", "g")}
	fetch := func(parts ...kgo.FetchPartition) kgo.Fetches {
		return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "t", Partitions: parts}}}}
	}
	recs := func(last int64) []*kgo.Record { return []*kgo.Record{{Offset: last - 1}, {Offset: last}} }

	// Partition 0 polled to offset 4 of 10 (6 behind), partition 1 to 19 of 20 (caught up).
	c.measureLag(fetch(kgo.FetchPartition{Partition: 0, HighWatermark: 10, Records: recs(3)},
		kgo.FetchPartition{Partition: 1, HighWatermark: 20, Records: recs(19)}))
	if got := testutil.ToFloat64(c.lagGauge); got != 6 {
		t.Errorf("lag = %v, want 6", got)
	}
	// A poll with nothing for partition 1 keeps its 0; partition 0 catches up.
	c.measureLag(fetch(kgo.FetchPartition{Partition: 0, HighWatermark: 12, Records: recs(11)}))
	if got := testutil.ToFloat64(c.lagGauge); got != 0 {
		t.Errorf("lag = %v, want 0", got)
	}
	// A lost partition stops counting.
	c.measureLag(fetch(kgo.FetchPartition{Partition: 1, HighWatermark: 30, Records: recs(24)}))
	c.forget([]int32{1})
	if got := testutil.ToFloat64(c.lagGauge); got != 0 {
		t.Errorf("lag after forget = %v, want 0", got)
	}
}
