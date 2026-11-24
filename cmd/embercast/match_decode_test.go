package main

import (
	"encoding/json"
	"testing"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/embed"
	"github.com/jrniemiec/embercast/internal/elog"
)

// decode takes clusters from any topic but -spikes, and drops a cluster
// whose centroid comes from a model with other dims.
func TestDecodeClustersTopicAndDims(t *testing.T) {
	r := &matchRun{emb: &embed.OpenAI{Dims: 3}, log: elog.Default(), spikes: bus.TopicSpikes}
	rec := func(n int) bus.Record {
		b, _ := json.Marshal(bus.Cluster{ID: "c", Centroid: make(bus.Floats, n)})
		return bus.Record{Value: b}
	}
	if it, ok := decode(rec(3), bus.TopicClustersNomic, r); !ok || it.cluster == nil || it.cluster.ID != "c" {
		t.Errorf("renamed clusters topic: ok=%v item=%+v", ok, it)
	}
	if _, ok := decode(rec(4), bus.TopicClusters, r); ok {
		t.Error("centroid of 4 numbers accepted with embed.dims 3")
	}
	if r.st.bad != 1 {
		t.Errorf("bad = %d, want 1", r.st.bad)
	}
	spike, _ := json.Marshal(bus.Spike{Title: "P"})
	if it, ok := decode(bus.Record{Value: spike}, bus.TopicSpikes, r); !ok || it.spike == nil {
		t.Errorf("spike: ok=%v item=%+v", ok, it)
	}
}
