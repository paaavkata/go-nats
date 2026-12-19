package gonats

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// fakeJS answers PublishMsg with err and records the subjects.
type fakeJS struct {
	jetstream.JetStream
	err      error
	subjects []string
}

func (f *fakeJS) PublishMsg(_ context.Context, m *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	f.subjects = append(f.subjects, m.Subject)
	return &jetstream.PubAck{}, f.err
}

func TestHandleMsgCountsResults(t *testing.T) {
	c := &Consumer{js: &fakeJS{}, config: &ConsumerConfig{MaxDeliver: 3}}
	reg := prometheus.NewRegistry()
	if err := c.RegisterMetrics(reg); err != nil {
		t.Fatal(err)
	}
	sub := subscription{topic: "job", stream: "job", durable: "g"}
	ok := func(*Message) error { return nil }
	fail := func(*Message) error { return errors.New("boom") }

	c.handleMsg(context.Background(), sub, &deferMsg{delivered: 1}, ok)
	c.handleMsg(context.Background(), sub, &deferMsg{delivered: 1}, fail) // redelivered
	c.handleMsg(context.Background(), sub, &deferMsg{delivered: 3}, fail) // last: dead letter

	for result, want := range map[string]float64{"ok": 1, "error": 1, "dead_letter": 1} {
		if got := testutil.ToFloat64(c.handled.WithLabelValues("job", result)); got != want {
			t.Errorf("handled{result=%s} = %v, want %v", result, got, want)
		}
	}
	if got := testutil.ToFloat64(c.deadLetters.WithLabelValues("job")); got != 1 {
		t.Errorf("gonats_dead_letter_total = %v, want 1", got)
	}
	if n := testutil.CollectAndCount(c.handlerDur); n != 1 {
		t.Errorf("duration series = %d, want 1 (topic job)", n)
	}

	// A second consumer in the same process shares the metrics.
	c2 := &Consumer{config: &ConsumerConfig{}}
	if err := c2.RegisterMetrics(reg); err != nil {
		t.Fatalf("second RegisterMetrics: %v", err)
	}
	if c2.handled != c.handled {
		t.Fatal("second consumer must reuse the registered vector")
	}
}

func TestMetricsNoopWithoutRegister(t *testing.T) {
	c := &Consumer{js: &fakeJS{}, config: &ConsumerConfig{MaxDeliver: 1}}
	c.handleMsg(context.Background(), subscription{topic: "t"}, &deferMsg{delivered: 1}, func(*Message) error { return errors.New("x") })
	p := &Producer{js: &fakeJS{}, topic: "t", config: &ProducerConfig{}}
	if err := p.publish(context.Background(), "t", "", "", 1); err != nil {
		t.Fatal(err)
	}
}

func TestProducerCountsPublishedByBaseTopic(t *testing.T) {
	js := &fakeJS{}
	p := &Producer{js: js, topic: "audit-events", scoped: true, config: &ProducerConfig{}}
	reg := prometheus.NewRegistry()
	if err := p.RegisterMetrics(reg); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, app := range []string{"fileconvert", "scantinel", "other"} {
		if err := p.SendScoped(ctx, app, "", 1); err != nil {
			t.Fatal(err)
		}
	}
	js.err = errors.New("no ack")
	if err := p.SendMessageWithContext(ctx, "", 1); err == nil {
		t.Fatal("want publish error")
	}
	if err := p.SendMessageWithContext(ctx, "", func() {}); err == nil {
		t.Fatal("want marshal error")
	}
	if got := testutil.ToFloat64(p.published.WithLabelValues("audit-events", "ok")); got != 3 {
		t.Errorf("published ok = %v, want 3", got)
	}
	if got := testutil.ToFloat64(p.published.WithLabelValues("audit-events", "error")); got != 2 {
		t.Errorf("published error = %v, want 2", got)
	}
	if n := testutil.CollectAndCount(p.published); n != 2 {
		t.Errorf("series = %d, want 2: topic must not carry the app id (subjects %v)", n, js.subjects)
	}
	p2 := &Producer{topic: "job", config: &ProducerConfig{}}
	if err := p2.RegisterMetrics(reg); err != nil || p2.published != p.published {
		t.Fatalf("second producer must reuse the metric: %v", err)
	}
}
