package config

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"

	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/cluster"
	"github.com/jrniemiec/embercast/internal/jsonc"
)

// Focus is a focus file (~/.embercast/config/focus-<name>.jsonc), given to work
// cluster with -focus: one topic area, clustered beside the general cluster
// with easier limits. Template: examples/config/focus-tech.jsonc.
type Focus struct {
	Name         string              `json:"name"`          // marks clusters and events, prefixes cluster IDs, names the lock, log and metrics
	Keywords     []string            `json:"keywords"`      // whole words or phrases, any case
	Domains      []string            `json:"domains"`       // link hosts; subdomains match too
	Feeds        map[string][]string `json:"feeds"`         // feed name -> account DIDs: all their posts go to one cluster per feed
	Threshold    float32             `json:"threshold"`     // replaces cluster.threshold
	SingletonTTL Duration            `json:"singleton_ttl"` // replaces cluster.singleton_ttl
	MinAuthors   int                 `json:"min_authors"`   // replaces cluster.min_authors
	Window       Duration            `json:"window"`        // replaces cluster.window
	Bucket       Duration            `json:"bucket"`        // replaces burst.bucket
	Recent       int                 `json:"recent"`        // replaces burst.recent: closed buckets scored together
	Floor        float64             `json:"floor"`         // replaces burst.floor: posts per bucket a new cluster is expected to get
	MinCount     int                 `json:"min_count"`     // replaces burst.min_count: posts in the recent buckets for a burst
}

// focusName is what a name may be: it goes into cluster IDs, file names and
// URLs.
var focusName = regexp.MustCompile(`^[a-z][a-z0-9]*$`)

// LoadFocus reads and checks a focus file. Unknown keys are an error, as in
// the main config.
func LoadFocus(path string) (Focus, error) {
	var f Focus
	data, err := os.ReadFile(path)
	if err != nil {
		return f, fmt.Errorf("focus: %w", err)
	}
	if err := jsonc.Unmarshal(data, &f); err != nil {
		return f, fmt.Errorf("focus %s: %w", path, err)
	}
	if err := f.Validate(); err != nil {
		return f, fmt.Errorf("focus %s: %w", path, err)
	}
	return f, nil
}

// Validate reports every bad value at once.
func (f Focus) Validate() error {
	var errs []error
	if !focusName.MatchString(f.Name) {
		errs = append(errs, fmt.Errorf("name %q: want lower-case letters and digits, starting with a letter", f.Name))
	}
	if len(f.Keywords) == 0 && len(f.Domains) == 0 {
		errs = append(errs, errors.New("keywords and domains are both empty: nothing would be kept"))
	}
	seen := map[string]string{} // DID -> feed
	for name, dids := range f.Feeds {
		if !focusName.MatchString(name) {
			errs = append(errs, fmt.Errorf("feeds: name %q: want lower-case letters and digits, starting with a letter", name))
		}
		if len(dids) == 0 {
			errs = append(errs, fmt.Errorf("feeds: %s has no accounts", name))
		}
		for _, d := range dids {
			if !strings.HasPrefix(d, "did:") {
				errs = append(errs, fmt.Errorf("feeds: %s: %q is not a DID", name, d))
			} else if other, ok := seen[d]; ok {
				errs = append(errs, fmt.Errorf("feeds: %s is in both %s and %s", d, other, name))
			}
			seen[d] = name
		}
	}
	if f.Threshold <= 0 || f.Threshold > 1 {
		errs = append(errs, errors.New("threshold must be in (0, 1]"))
	}
	if f.SingletonTTL <= 0 || f.SingletonTTL > f.Window {
		errs = append(errs, errors.New("singleton_ttl must be positive and at most window"))
	}
	if f.Bucket <= 0 {
		errs = append(errs, errors.New("bucket must be positive"))
	}
	if f.Recent < 1 {
		errs = append(errs, errors.New("recent must be at least 1"))
	}
	if f.MinAuthors < 1 {
		errs = append(errs, errors.New("min_authors must be at least 1"))
	}
	if f.Window <= 0 {
		errs = append(errs, errors.New("window must be positive"))
	}
	if f.Floor <= 0 {
		errs = append(errs, errors.New("floor must be positive"))
	}
	if f.MinCount < 1 {
		errs = append(errs, errors.New("min_count must be at least 1"))
	}
	return errors.Join(errs...)
}

// Apply returns cc and bc with the focus file's limits, and cc with its name.
func (f Focus) Apply(cc cluster.Config, bc burst.Config) (cluster.Config, burst.Config) {
	cc.Threshold, cc.SingletonTTL = f.Threshold, f.SingletonTTL.D()
	cc.MinAuthors, cc.Window, cc.Focus = f.MinAuthors, f.Window.D(), f.Name
	bc.Bucket, bc.Recent = f.Bucket.D(), f.Recent
	bc.Floor, bc.MinCount = f.Floor, f.MinCount
	cc.Feeds = nil
	for name, dids := range f.Feeds {
		for _, d := range dids {
			if cc.Feeds == nil {
				cc.Feeds = map[string]string{}
			}
			cc.Feeds[d] = name
		}
	}
	return cc, bc
}

// Filter returns the post filter for the focus file's keywords and domains.
// A feed's accounts are kept whatever they post.
func (f Focus) Filter() *cluster.Filter {
	flt := cluster.NewFilter(f.Keywords, f.Domains)
	for _, dids := range f.Feeds {
		flt.KeepAuthors(dids...)
	}
	return flt
}
