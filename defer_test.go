package gonats

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// deferMsg records how handleMsg settles a message on a given delivery.
type deferMsg struct {
	fakeMsg
	delivered uint64
	nakDelay  time.Duration
	naked     bool
	acked     bool
	termed    bool
}

func (m *deferMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{NumDelivered: m.delivered, Timestamp: time.Unix(1700000000, 0)}, nil
}
func (m *deferMsg) NakWithDelay(d time.Duration) error { m.naked, m.nakDelay = true, d; return nil }
func (m *deferMsg) Ack() error                         { m.acked = true; return nil }
func (m *deferMsg) Term() error                        { m.termed = true; return nil }

func TestHandleMsgDeferNaksWithExactDelayEvenOnLastDelivery(t *testing.T) {
	c := &Consumer{config: &ConsumerConfig{MaxDeliver: 1}}
	if err := c.RegisterMetrics(prometheus.NewRegistry()); err != nil {
		t.Fatal(err)
	}
	for _, outcome := range []error{Defer(17 * time.Second), fmt.Errorf("wrapped: %w", Defer(17*time.Second))} {
		m := &deferMsg{delivered: 1} // last delivery: a plain error would dead-letter here
		c.handleMsg(context.Background(), subscription{topic: "t"}, m, func(*Message) error { return outcome })
		if !m.naked || m.nakDelay != 17*time.Second || m.acked || m.termed {
			t.Fatalf("%v: naked=%v delay=%v acked=%v termed=%v, want Nak 17s only", outcome, m.naked, m.nakDelay, m.acked, m.termed)
		}
	}
	if n := testutil.ToFloat64(c.deadLetters.WithLabelValues("t")); n != 0 {
		t.Fatalf("gonats_dead_letter_total = %v, want 0", n)
	}
}

func TestToMessageCarriesStreamTimestamp(t *testing.T) {
	m := toMessage("t", &deferMsg{delivered: 3})
	if !m.Timestamp.Equal(time.Unix(1700000000, 0)) {
		t.Fatalf("Timestamp = %v", m.Timestamp)
	}
}

func TestApplyConsumerDefaultsKeepsUnlimitedMaxDeliver(t *testing.T) {
	cfg := &ConsumerConfig{MaxDeliver: -1}
	applyConsumerDefaults(cfg)
	if cfg.MaxDeliver != -1 {
		t.Fatalf("MaxDeliver = %d, want -1", cfg.MaxDeliver)
	}
}

// A deferred message is offered again after the delay, 10 times, and never
// reaches the dead-letter stream.
func TestIntegrationDeferRedeliversWithoutDLQ(t *testing.T) {
	url, js := testServer(t)
	t.Setenv(EnvStreamReplicas, "")
	t.Setenv(EnvEnvironment, "")
	topic := uniqueTopic(t, js)
	ctx := context.Background()
	t.Cleanup(func() { _ = js.DeleteStream(ctx, DeadLetterStream) })

	prod, err := NewProducer(&ProducerConfig{URLs: []string{url}, Topic: topic})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	if err := prod.SendMessage("k", payload{1}); err != nil {
		t.Fatal(err)
	}

	cons, err := NewConsumer(&ConsumerConfig{
		URLs: []string{url}, GroupID: "defer-grp", Topics: []string{topic}, MaxDeliver: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()

	const delay = 100 * time.Millisecond
	seen := make(chan time.Time, 32)
	runCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	offers := 0 // serial consumer: no lock needed
	go func() {
		_ = cons.ConsumeMessages(runCtx, func(*Message) error {
			seen <- time.Now()
			if offers++; offers <= 10 {
				return Defer(delay)
			}
			return nil
		})
	}()

	var prev time.Time
	for i := 0; i < 11; i++ {
		at := waitTime(t, seen)
		if i > 0 && at.Sub(prev) < delay {
			t.Fatalf("offer %d came %v after the previous one, want >= %v", i+1, at.Sub(prev), delay)
		}
		prev = at
	}
	cancel()

	if s, err := js.Stream(ctx, DeadLetterStream); err == nil {
		info, _ := s.Info(ctx)
		if info != nil && info.State.Msgs != 0 {
			t.Fatalf("dead-letter stream has %d messages after 10 defers, want 0", info.State.Msgs)
		}
	}
}

// An existing durable created with MaxDeliver 5 is updated to unlimited.
func TestIntegrationReconcileMaxDeliverToUnlimited(t *testing.T) {
	url, js := testServer(t)
	t.Setenv(EnvStreamReplicas, "")
	t.Setenv(EnvEnvironment, "")
	topic := uniqueTopic(t, js)
	ctx := context.Background()

	ensure := func(maxDeliver int) int {
		t.Helper()
		c, err := NewConsumer(&ConsumerConfig{URLs: []string{url}, GroupID: "unlimited-grp", Topics: []string{topic}, MaxDeliver: maxDeliver})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		cons, err := c.ensureConsumer(ctx, c.subs[0])
		if err != nil {
			t.Fatal(err)
		}
		info, err := cons.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return info.Config.MaxDeliver
	}
	if got := ensure(0); got != DefaultConsumerMaxDeliver {
		t.Fatalf("created MaxDeliver = %d, want %d", got, DefaultConsumerMaxDeliver)
	}
	if got := ensure(-1); got != -1 {
		t.Fatalf("reconciled MaxDeliver = %d, want -1 (unlimited)", got)
	}
	if got := ensure(-1); got != -1 { // second start: no drift, stays unlimited
		t.Fatalf("MaxDeliver after restart = %d, want -1", got)
	}
}

func waitTime(t *testing.T, ch <-chan time.Time) time.Time {
	t.Helper()
	select {
	case at := <-ch:
		return at
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for redelivery")
		return time.Time{}
	}
}
