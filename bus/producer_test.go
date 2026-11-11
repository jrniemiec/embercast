package bus

import (
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestDeliveredDropsBadRecord(t *testing.T) {
	p := &Producer{topic: TopicPosts}
	p.delivered(&kgo.Record{Key: []byte("did:plc:x"), Value: []byte("{}")}, kerr.MessageTooLarge)
	if err := p.failed(); err != nil {
		t.Fatalf("a too-large record stopped the producer: %v", err)
	}
}

func TestDeliveredOtherErrorIsSticky(t *testing.T) {
	p := &Producer{topic: TopicPosts}
	r := &kgo.Record{Key: []byte("did:plc:x")}
	p.delivered(r, kerr.TopicAuthorizationFailed)
	p.delivered(r, nil)
	if err := p.failed(); !errors.Is(err, kerr.TopicAuthorizationFailed) {
		t.Fatalf("failed() = %v, want the first delivery error", err)
	}
}
