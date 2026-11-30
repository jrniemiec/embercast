package config

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/cluster"
)

func TestExampleFocusLoads(t *testing.T) {
	f, err := LoadFocus(filepath.Join("..", "..", "examples", "config", "focus-tech.jsonc"))
	if err != nil {
		t.Fatal(err)
	}
	if f.Name != "tech" || f.MinAuthors != 3 || f.Window.D() != 6*time.Hour || f.Floor != 0.2 || f.MinCount != 3 ||
		len(f.Keywords) == 0 || len(f.Domains) == 0 {
		t.Fatalf("focus %+v", f)
	}
	cc, bc := f.Apply(cluster.DefaultConfig(), burst.DefaultConfig())
	if cc.Focus != "tech" || cc.MinAuthors != 3 || cc.Window != 6*time.Hour || cc.Threshold != cluster.DefaultThreshold {
		t.Fatalf("applied %+v", cc)
	}
	if bc.Floor != 0.2 || bc.MinCount != 3 || bc.StartRatio != burst.DefaultConfig().StartRatio {
		t.Fatalf("applied burst %+v", bc)
	}
	if cc.Feeds["did:plc:nw6p3d24ytsnonusaazomao7"] != "aws" {
		t.Fatalf("feeds %v", cc.Feeds)
	}
	if err := errors.Join(cc.Validate(), bc.Validate()); err != nil {
		t.Fatal(err)
	}
}

func TestLoadFocusErrors(t *testing.T) {
	for _, c := range []struct{ body, want string }{
		{`{"name": "tech", "keywords": ["x"], "domains": [], "min_authors": 3, "window": "6h", "floor": 0.2, "min_count": 5, "extra": 1}`, `unknown field "extra"`},
		{`{"name": "Tech-1", "keywords": ["x"], "domains": [], "min_authors": 3, "window": "6h", "floor": 0.2, "min_count": 5}`, `name "Tech-1"`},
		{`{"name": "tech", "keywords": [], "domains": [], "min_authors": 3, "window": "6h", "floor": 0.2, "min_count": 5}`, "both empty"},
		{`{"name": "tech", "keywords": ["x"], "domains": [], "feeds": {"aws": ["aws-news.com"]}, "min_authors": 3, "window": "6h", "floor": 0.2, "min_count": 5}`, "not a DID"},
		{`{"name": "tech", "keywords": ["x"], "domains": [], "feeds": {"a": ["did:x"], "b": ["did:x"]}, "min_authors": 3, "window": "6h", "floor": 0.2, "min_count": 5}`, "is in both"},
		{`{"name": "tech", "keywords": ["x"], "domains": [], "feeds": {"aws": []}, "min_authors": 3, "window": "6h", "floor": 0.2, "min_count": 5}`, "no accounts"},
		{`{"name": "tech", "keywords": ["x"], "domains": [], "window": "6h", "floor": 0.2, "min_count": 5}`, "min_authors"},
		{`{"name": "tech", "keywords": ["x"], "domains": [], "min_authors": 3, "floor": 0.2, "min_count": 5}`, "window must be positive"},
		{`{"name": "tech", "keywords": ["x"], "domains": [], "min_authors": 3, "window": "6h", "min_count": 5}`, "floor must be positive"},
		{`{"name": "tech", "keywords": ["x"], "domains": [], "min_authors": 3, "window": "6h", "floor": 0.2}`, "min_count must be at least 1"},
	} {
		_, err := LoadFocus(writeFile(t, c.body))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err %v, want %q", c.body, err, c.want)
		}
	}
	if _, err := LoadFocus(filepath.Join(t.TempDir(), "none.jsonc")); err == nil {
		t.Error("missing file: no error")
	}
}
