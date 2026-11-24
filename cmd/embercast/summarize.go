package main

import (
	"context"
	"slices"
	"time"

	"github.com/jrniemiec/embercast/classify"
	"github.com/jrniemiec/embercast/event"
	"github.com/jrniemiec/embercast/internal/elog"
)

// summaryReq asks for one event's headline and summary. It carries copies,
// so the worker never touches an event, which only the main loop may.
type summaryReq struct {
	id string
	n  int // sightings when asked
	in classify.EventInput
}

type summaryRes struct {
	id    string
	n     int
	reply classify.EventReply
	calls []classify.Call
	err   error
}

// summarizer calls classify on one goroutine of its own, like titler, so a
// slow model never holds up matching.
type summarizer struct {
	cl      *classify.Classifier
	reqs    chan summaryReq
	results chan summaryRes
	done    chan struct{}
}

func startSummarizer(ctx context.Context, cl *classify.Classifier) *summarizer {
	s := &summarizer{cl: cl, reqs: make(chan summaryReq, 16), results: make(chan summaryRes, 16), done: make(chan struct{})}
	go s.run(ctx)
	return s
}

func (s *summarizer) run(ctx context.Context) {
	defer close(s.done)
	for req := range s.reqs {
		reply, calls, err := s.cl.Summarize(ctx, req.in)
		select {
		case s.results <- summaryRes{id: req.id, n: req.n, reply: reply, calls: calls, err: err}:
		case <-ctx.Done():
			return
		}
	}
}

// ask queues req, or reports false when the queue is full.
func (s *summarizer) ask(req summaryReq) bool {
	select {
	case s.reqs <- req:
		return true
	default:
		return false
	}
}

// stop ends the worker once its current call returns; ctx must be done
// first, or the call runs to its timeout.
func (s *summarizer) stop() {
	close(s.reqs)
	<-s.done
}

// summaryState is where one event's summaries stand.
type summaryState struct {
	n       int       // sightings at the last summary asked for
	at      time.Time // wall time of the last summary asked for
	due     bool      // a summary is wanted; asked once summary_every has passed
	pending bool      // asked, no reply yet
}

// noteSummary marks e due for a summary: the first one once it has
// summary_min_sightings, then on confirmation, a merge, or summary_after
// new sightings.
func (r *matchRun) noteSummary(e *event.Event, ch event.Change) {
	if r.sum == nil || e.State == event.Closed || len(e.Sightings) < r.sumMin {
		return
	}
	st := r.sums[e.ID]
	if st == nil {
		st = &summaryState{}
		r.sums[e.ID] = st
	}
	if st.at.IsZero() || ch == event.ChangeConfirmed || ch == changeMerged || len(e.Sightings)-st.n >= r.sumAfter {
		st.due = true
	}
}

// changeMerged marks noteSummary's call for the surviving event of a merge.
const changeMerged event.Change = "merged into"

// askSummaries asks for the summaries that are due and whose event has not
// had one for summary_every, largest events first. Closed events are
// forgotten.
func (r *matchRun) askSummaries() {
	if r.sum == nil || !r.live {
		return
	}
	var due []*event.Event
	for id, st := range r.sums {
		e := r.w.Get(id)
		if e == nil {
			delete(r.sums, id)
			continue
		}
		if st.due && !st.pending && time.Since(st.at) >= r.sumEvery {
			due = append(due, e)
		}
	}
	slices.SortFunc(due, func(a, b *event.Event) int { return len(b.Sightings) - len(a.Sightings) })
	for _, e := range due {
		if r.sum.cl.Budget.Exhausted() {
			return
		}
		if !r.sum.ask(summaryReq{id: e.ID, n: len(e.Sightings), in: eventInput(e)}) {
			return // queue full: the rest are asked at the next call
		}
		st := r.sums[e.ID]
		st.due, st.pending, st.at, st.n = false, true, time.Now(), len(e.Sightings)
	}
}

// eventInput is what the model sees of e: its sightings, most voices first.
func eventInput(e *event.Event) classify.EventInput {
	ss := slices.Clone(e.Sightings)
	slices.SortStableFunc(ss, func(a, b event.Sighting) int { return b.Voices - a.Voices })
	in := classify.EventInput{Families: e.Families()}
	for _, s := range ss {
		es := classify.EventSighting{Source: s.Source, Kind: s.Kind, Voices: s.Voices, Title: s.Title, Description: s.Description}
		for _, l := range s.Links {
			es.Links = append(es.Links, l.Title)
		}
		in.Sightings = append(in.Sightings, es)
	}
	return in
}

// summarized puts a reply on its event and publishes it. An event closed
// meanwhile is skipped.
func (r *matchRun) summarized(res summaryRes) error {
	r.recordCalls(res.id, res.calls)
	if st := r.sums[res.id]; st != nil {
		st.pending = false
	}
	in, out := 0, 0
	for _, c := range res.calls {
		in += c.Usage.InputTokens
		out += c.Usage.OutputTokens
	}
	r.st.tokensIn += in
	r.st.tokensOut += out
	if res.err != nil {
		r.st.summaryFailed++
		matchSummaries.WithLabelValues("failed").Inc()
		r.log.Warn(elog.MsgSummaryFailed, elog.Event, res.id, "calls", len(res.calls), elog.Err, res.err.Error())
		return nil
	}
	e := r.w.Get(res.id)
	if e == nil {
		return nil
	}
	r.st.summarized++
	matchSummaries.WithLabelValues("ok").Inc()
	old := e.Title
	model := ""
	if len(res.calls) > 0 {
		model = res.calls[len(res.calls)-1].Model // the call whose reply was accepted
	}
	e.SetSummary(res.reply.Title, res.reply.Summary, model, res.reply.Mixed, r.clock)
	r.log.Info(elog.MsgEventSummarized, elog.Event, e.ID, elog.Title, e.Title, "old_title", old, "summary", e.Summary,
		"mixed", e.Mixed, "sightings", res.n, elog.State, e.State, elog.Model, model, "prompt", classify.EventPrompt,
		"tokens_in", in, "tokens_out", out)
	return r.publish(e)
}

// recordCalls publishes calls to the -calls topic, subject the event ID. A failure
// is logged, not returned: losing a record must not stop matching.
func (r *matchRun) recordCalls(id string, calls []classify.Call) {
	if r.calls == nil || len(calls) == 0 {
		return
	}
	for _, c := range calls {
		if err := r.calls.Write(c.Message(id, procEnv)); err != nil {
			r.log.Warn(elog.MsgPublishErr, elog.Topic, r.callsTopic, elog.Event, id, elog.Err, err.Error())
			return
		}
	}
	if err := r.calls.Flush(); err != nil {
		r.log.Warn(elog.MsgPublishErr, elog.Topic, r.callsTopic, elog.Event, id, elog.Err, err.Error())
	}
}
