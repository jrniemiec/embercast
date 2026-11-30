package cluster

import (
	"math/rand/v2"
	"testing"
	"time"
)

func TestFeedPostsShareOneCluster(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	cfg := DefaultConfig()
	cfg.Focus, cfg.Samples = "tech", 2
	cfg.Feeds = map[string]string{"did:bot1": "aws", "did:bot2": "aws"}
	s := NewSet(cfg)

	// Two feed posts about different things: one cluster, its fixed ID.
	a, isNew := assign(t, s, post(r, 0, "did:bot1", t0), t0)
	b, _ := assign(t, s, post(r, 5, "did:bot2", t0.Add(time.Minute)), t0.Add(time.Minute))
	if !isNew || a != b || a.ID != "tech-feed-aws" || a.Total != 2 {
		t.Fatalf("feed cluster %q total %d, same %v", a.ID, a.Total, a == b)
	}
	// A third: samples are the newest two, newest first.
	c3 := post(r, 7, "did:bot1", t0.Add(2*time.Minute))
	assign(t, s, c3, t0.Add(2*time.Minute))
	if len(a.Samples) != 2 || a.Samples[0].URI != c3.URI {
		t.Fatalf("samples %+v", a.Samples)
	}
	// Another author on the same story as a feed post does not join it.
	h, _ := assign(t, s, post(r, 0, "did:human", t0.Add(3*time.Minute)), t0.Add(3*time.Minute))
	if h == a {
		t.Fatal("a non-feed post joined the feed cluster")
	}
}
