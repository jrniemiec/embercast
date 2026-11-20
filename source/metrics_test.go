package source

import (
	"testing"
	"time"

	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestStatsCountMetrics(t *testing.T) {
	st := newStats("test")
	at := time.Unix(1_700_000_000, 500_000_000)
	st.readOne(at)
	st.keep()
	st.clamp()
	st.readOne(time.Time{}) // no stream time: the newest one stays
	st.drop(dropBadJSON)
	if st.read != 2 || st.kept != 1 || st.clamped != 1 || st.dropped[dropBadJSON] != 1 {
		t.Errorf("stats line = %+v", st)
	}
	for name, got := range map[string]float64{
		"items":   testutil.ToFloat64(itemsTotal.WithLabelValues("test")),
		"kept":    testutil.ToFloat64(keptTotal.WithLabelValues("test")),
		"clamped": testutil.ToFloat64(clampedTotal.WithLabelValues("test")),
		"dropped": testutil.ToFloat64(droppedTotal.WithLabelValues("test", dropBadJSON)),
	} {
		want := 1.0
		if name == "items" {
			want = 2
		}
		if got != want {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	if got := testutil.ToFloat64(lastItemTime.WithLabelValues("test")); got != 1_700_000_000.5 {
		t.Errorf("last item time = %v", got)
	}
	// The stats line starts a new interval; the metrics keep counting.
	st.write(elog.Default())
	if st.read != 0 || testutil.ToFloat64(itemsTotal.WithLabelValues("test")) != 2 {
		t.Errorf("after write: read %d, items %v", st.read, testutil.ToFloat64(itemsTotal.WithLabelValues("test")))
	}
}
