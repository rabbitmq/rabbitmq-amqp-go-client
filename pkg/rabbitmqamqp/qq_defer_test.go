package rabbitmqamqp

import (
	"context"
	"strings"
	"time"

	"github.com/Azure/go-amqp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Tests for DeliveryContext.Defer / DeferAt (deferral tokens, quorum queues, RabbitMQ 4.4+).

// ─── unit tests (no broker needed) ───────────────────────────────────────────

var _ = Describe("Deferral token annotations", func() {
	now := time.Now()

	It("builds the annotations from a delay", func() {
		ann, err := buildDeferralAnnotations(true, "my-token", 30*time.Second, time.Time{}, now)
		Expect(err).To(BeNil())
		Expect(ann["x-opt-deferral-token"]).To(Equal("my-token"))
		deliveryTime := ann["x-opt-delivery-time"].(int64)
		Expect(deliveryTime).To(BeNumerically(">=", now.Add(30*time.Second).UnixMilli()))
		Expect(deliveryTime).To(BeNumerically("<=", now.Add(30*time.Second).UnixMilli()+1))
	})

	It("uses the exact delivery time when it has millisecond precision", func() {
		when := time.UnixMilli(now.Add(5 * time.Minute).UnixMilli())
		ann, err := buildDeferralAnnotations(true, "my-token", 0, when, now)
		Expect(err).To(BeNil())
		Expect(ann["x-opt-delivery-time"]).To(Equal(when.UnixMilli()))
	})

	It("rounds the delivery time up to the next millisecond", func() {
		when := time.UnixMilli(now.Add(time.Minute).UnixMilli()).Add(time.Nanosecond)
		ann, err := buildDeferralAnnotations(true, "t", 0, when, now)
		Expect(err).To(BeNil())
		Expect(ann["x-opt-delivery-time"]).To(Equal(when.UnixMilli() + 1))
	})

	It("never sends a delivery time that is not after now for a sub-millisecond delay", func() {
		ann, err := buildDeferralAnnotations(true, "t", time.Nanosecond, time.Time{}, now)
		Expect(err).To(BeNil())
		Expect(ann["x-opt-delivery-time"].(int64)).To(BeNumerically(">", now.UnixMilli()))
	})

	It("accepts a token of exactly the maximum size", func() {
		_, err := buildDeferralAnnotations(true, strings.Repeat("a", MaxDeferralTokenBytes), time.Second, time.Time{}, now)
		Expect(err).To(BeNil())
	})

	It("rejects when the broker does not support deferral tokens", func() {
		_, err := buildDeferralAnnotations(false, "t", time.Second, time.Time{}, now)
		Expect(err).To(MatchError(ErrDeferralNotSupported))
		_, err = buildDeferralAnnotations(false, "t", 0, now.Add(time.Minute), now)
		Expect(err).To(MatchError(ErrDeferralNotSupported))
	})

	It("rejects an empty token", func() {
		_, err := buildDeferralAnnotations(true, "", time.Second, time.Time{}, now)
		Expect(err).To(MatchError(ErrInvalidDeferralToken))
	})

	It("limits the token in UTF-8 bytes, not characters", func() {
		_, err := buildDeferralAnnotations(true, strings.Repeat("a", MaxDeferralTokenBytes+1), time.Second, time.Time{}, now)
		Expect(err).To(MatchError(ErrInvalidDeferralToken))

		multiByte := strings.Repeat("é", 129) // 129 chars, 258 bytes
		_, err = buildDeferralAnnotations(true, multiByte, time.Second, time.Time{}, now)
		Expect(err).To(MatchError(ErrInvalidDeferralToken))
	})

	It("rejects a non-positive delay", func() {
		for _, d := range []time.Duration{0, -time.Second} {
			_, err := buildDeferralAnnotations(true, "t", d, time.Time{}, now)
			Expect(err).To(MatchError(ErrInvalidDeferralTime))
		}
	})

	It("rejects a delivery time that is not in the future", func() {
		_, err := buildDeferralAnnotations(true, "t", 0, now.Add(-5*time.Second), now)
		Expect(err).To(MatchError(ErrInvalidDeferralTime))
		_, err = buildDeferralAnnotations(true, "t", 0, now, now)
		Expect(err).To(MatchError(ErrInvalidDeferralTime))
	})
})

var _ = Describe("DeliveryContext Defer validation", func() {
	// The receiver is nil: validation must fail before the receiver is touched,
	// which also proves the message is not settled by a failed call.
	It("Defer and DeferAt fail on an unsupported broker without settling", func() {
		dc := &DeliveryContext{message: &amqp.Message{}}
		Expect(dc.Defer(context.Background(), "t", time.Second)).To(MatchError(ErrDeferralNotSupported))
		Expect(dc.DeferAt(context.Background(), "t", time.Now().Add(time.Minute))).To(MatchError(ErrDeferralNotSupported))
	})

	It("Defer and DeferAt fail on invalid arguments without settling", func() {
		dc := &DeliveryContext{message: &amqp.Message{}, deferralSupported: true}
		Expect(dc.Defer(context.Background(), "", time.Second)).To(MatchError(ErrInvalidDeferralToken))
		Expect(dc.Defer(context.Background(), "t", 0)).To(MatchError(ErrInvalidDeferralTime))
		Expect(dc.DeferAt(context.Background(), strings.Repeat("a", 257), time.Now().Add(time.Minute))).To(MatchError(ErrInvalidDeferralToken))
		Expect(dc.DeferAt(context.Background(), "t", time.Now().Add(-time.Second))).To(MatchError(ErrInvalidDeferralTime))
	})

	It("PreSettledDeliveryContext returns ErrPreSettledMessageDisposed", func() {
		dc := &PreSettledDeliveryContext{message: &amqp.Message{}}
		Expect(dc.Defer(context.Background(), "t", time.Second)).To(MatchError(ErrPreSettledMessageDisposed))
		Expect(dc.DeferAt(context.Background(), "t", time.Now().Add(time.Minute))).To(MatchError(ErrPreSettledMessageDisposed))
	})

	It("TimedOutDeliveryContext returns ErrDeliveryReleaseInvalidOperation", func() {
		dc := &TimedOutDeliveryContext{message: &amqp.Message{}}
		Expect(dc.Defer(context.Background(), "t", time.Second)).To(MatchError(ErrDeliveryReleaseInvalidOperation))
		Expect(dc.DeferAt(context.Background(), "t", time.Now().Add(time.Minute))).To(MatchError(ErrDeliveryReleaseInvalidOperation))
	})

	It("featuresAvailable reports deferral support from 4.4", func() {
		Expect((&featuresAvailable{is44rMore: true}).isDeferralTokenSupported()).To(BeTrue())
		Expect((&featuresAvailable{is43rMore: true}).isDeferralTokenSupported()).To(BeFalse())
		Expect((*featuresAvailable)(nil).isDeferralTokenSupported()).To(BeFalse())
	})
})

// ─── integration tests (need a broker) ───────────────────────────────────────

var _ = Describe("DeliveryContext Defer integration", func() {
	const tokenAnnotation = "x-opt-deferral-token"
	var connection *AmqpConnection

	BeforeEach(func() {
		conn, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		connection = conn
		DeferCleanup(func() { _ = connection.Close(context.Background()) })
	})

	declareQuorum := func(name string) {
		_, err := connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{Name: name})
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = connection.Management().DeleteQueue(context.Background(), name) })
	}

	deferAndWait := func(qName string, minElapsed time.Duration, deferFn func(ctx context.Context, dc IDeliveryContext) error) {
		declareQuorum(qName)
		publishMessages(qName, 1)

		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = consumer.Close(context.Background()) })

		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		start := time.Now()
		Expect(deferFn(context.Background(), dc)).To(BeNil())

		receiveCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		DeferCleanup(cancel)
		redelivered, err := consumer.Receive(receiveCtx)
		Expect(err).To(BeNil())
		// tolerance: broker and client clocks can differ slightly
		Expect(time.Since(start)).To(BeNumerically(">=", minElapsed-500*time.Millisecond))
		Expect(redelivered.Message().Annotations[tokenAnnotation]).To(Equal("my-token"))
		Expect(redelivered.Accept(context.Background())).To(BeNil())

		n, err := connection.Management().PurgeQueue(context.Background(), qName)
		Expect(err).To(BeNil())
		Expect(n).To(Equal(0))
	}

	It("Defer redelivers after the delay with the token", func() {
		if !connection.featuresAvailable.is44rMore {
			Skip("requires RabbitMQ 4.4+ for deferral tokens")
		}
		delay := 2 * time.Second
		deferAndWait(generateNameWithDateTime("qq defer delay"), delay, func(ctx context.Context, dc IDeliveryContext) error {
			return dc.Defer(ctx, "my-token", delay)
		})
	})

	It("DeferAt redelivers at the delivery time with the token", func() {
		if !connection.featuresAvailable.is44rMore {
			Skip("requires RabbitMQ 4.4+ for deferral tokens")
		}
		delay := 2 * time.Second
		deferAndWait(generateNameWithDateTime("qq defer at"), delay, func(ctx context.Context, dc IDeliveryContext) error {
			return dc.DeferAt(ctx, "my-token", time.Now().Add(delay))
		})
	})

	It("invalid arguments fail and leave the message settleable", func() {
		if !connection.featuresAvailable.is44rMore {
			Skip("requires RabbitMQ 4.4+ for deferral tokens")
		}
		qName := generateNameWithDateTime("qq defer invalid")
		declareQuorum(qName)
		publishMessages(qName, 1)

		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = consumer.Close(context.Background()) })

		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(dc.Defer(context.Background(), "", time.Second)).To(MatchError(ErrInvalidDeferralToken))
		Expect(dc.Defer(context.Background(), strings.Repeat("a", 257), time.Second)).To(MatchError(ErrInvalidDeferralToken))
		Expect(dc.Defer(context.Background(), "t", 0)).To(MatchError(ErrInvalidDeferralTime))
		Expect(dc.DeferAt(context.Background(), "t", time.Now().Add(-5*time.Second))).To(MatchError(ErrInvalidDeferralTime))
		// nothing was settled by the failed calls
		Expect(dc.Accept(context.Background())).To(BeNil())

		n, err := connection.Management().PurgeQueue(context.Background(), qName)
		Expect(err).To(BeNil())
		Expect(n).To(Equal(0))
	})

	It("Defer is rejected on brokers older than 4.4", func() {
		if connection.featuresAvailable.is44rMore {
			Skip("only meaningful on RabbitMQ older than 4.4")
		}
		qName := generateNameWithDateTime("qq defer unsupported")
		declareQuorum(qName)
		publishMessages(qName, 1)

		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = consumer.Close(context.Background()) })

		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(dc.Defer(context.Background(), "t", time.Second)).To(MatchError(ErrDeferralNotSupported))
		Expect(dc.Accept(context.Background())).To(BeNil())
	})
})
