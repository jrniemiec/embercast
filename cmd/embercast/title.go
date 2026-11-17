package main

import (
	"context"

	"github.com/jrniemiec/embercast/classify"
)

// maxTitleTries is how many title requests work cluster makes per cluster;
// each may make classify.tries calls.
const maxTitleTries = 2

// titleReq asks for one cluster's title. It carries copies, so the worker
// never touches a cluster, which only the main loop may.
type titleReq struct {
	id string
	in classify.TitleInput
}

type titleRes struct {
	id    string
	reply classify.TitleReply
	calls []classify.Call
	err   error
}

// titler calls classify on one goroutine of its own, so a slow model never
// holds up clustering. The main loop sends to reqs without blocking and
// reads results after each poll.
type titler struct {
	cl      *classify.Classifier
	reqs    chan titleReq
	results chan titleRes
	done    chan struct{}
}

func startTitler(ctx context.Context, cl *classify.Classifier) *titler {
	t := &titler{cl: cl, reqs: make(chan titleReq, 16), results: make(chan titleRes, 16), done: make(chan struct{})}
	go t.run(ctx)
	return t
}

func (t *titler) run(ctx context.Context) {
	defer close(t.done)
	for req := range t.reqs {
		reply, calls, err := t.cl.Title(ctx, req.in)
		select {
		case t.results <- titleRes{id: req.id, reply: reply, calls: calls, err: err}:
		case <-ctx.Done():
			return
		}
	}
}

// ask queues req, or reports false when the queue is full.
func (t *titler) ask(req titleReq) bool {
	select {
	case t.reqs <- req:
		return true
	default:
		return false
	}
}

// stop ends the worker once its current call returns; ctx must be done
// first, or the call runs to its timeout.
func (t *titler) stop() {
	close(t.reqs)
	<-t.done
}
