package rabbitmqamqp

import (
	"context"
	"fmt"
	"sync"

	"github.com/Azure/go-amqp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"time"
)

var _ = Describe("NewConsumer tests", func() {

	It("AMQP NewConsumer should fail due to context cancellation", func() {
		qName := generateNameWithDateTime("AMQP NewConsumer should fail due to context cancellation")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())

		queue, err := connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
			Name: qName,
		})
		Expect(err).To(BeNil())
		Expect(queue).NotTo(BeNil())

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
		cancel()
		_, err = connection.NewConsumer(ctx, qName, &ConsumerOptions{})
		Expect(err).NotTo(BeNil())
		Expect(err.Error()).To(ContainSubstring("context canceled"))
		Expect(connection.Management().DeleteQueue(context.Background(), qName)).To(BeNil())
		Expect(connection.Close(context.Background())).To(BeNil())
	})

	It("AMQP NewConsumer should ack and empty the queue", func() {
		qName := generateNameWithDateTime("AMQP NewConsumer should ack and empty the queue")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		queue, err := connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
			Name: qName,
		})
		Expect(err).To(BeNil())
		Expect(queue).NotTo(BeNil())
		publishMessages(qName, 10)
		consumer, err := connection.NewConsumer(context.Background(), qName, &ConsumerOptions{SettleStrategy: ExplicitSettle})
		Expect(err).To(BeNil())
		Expect(consumer).NotTo(BeNil())
		Expect(consumer).To(BeAssignableToTypeOf(&Consumer{}))
		for i := 0; i < 10; i++ {
			dc, err := consumer.Receive(context.Background())
			Expect(err).To(BeNil())
			Expect(dc.Message()).NotTo(BeNil())
			Expect(dc.Accept(context.Background())).To(BeNil())
		}
		nMessages, err := connection.Management().PurgeQueue(context.Background(), qName)
		Expect(err).To(BeNil())
		Expect(nMessages).To(Equal(0))
		Expect(consumer.Close(context.Background())).To(BeNil())
		Expect(connection.Management().DeleteQueue(context.Background(), qName)).To(BeNil())
		Expect(connection.Close(context.Background())).To(BeNil())
	})

	It("AMQP NewConsumer should requeue the message to the queue", func() {

		qName := generateNameWithDateTime("AMQP NewConsumer should requeue the message to the queue")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		queue, err := connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
			Name: qName,
		})
		Expect(err).To(BeNil())
		Expect(queue).NotTo(BeNil())
		publishMessages(qName, 1)
		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		Expect(consumer).NotTo(BeNil())
		Expect(consumer).To(BeAssignableToTypeOf(&Consumer{}))
		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(dc.Message()).NotTo(BeNil())
		Expect(dc.Requeue(context.Background())).To(BeNil())
		Expect(consumer.Close(context.Background())).To(BeNil())
		Expect(err).To(BeNil())
		nMessages, err := connection.Management().PurgeQueue(context.Background(), qName)
		Expect(err).To(BeNil())
		Expect(nMessages).To(Equal(1))
		Expect(connection.Management().DeleteQueue(context.Background(), qName)).To(BeNil())
		Expect(connection.Close(context.Background())).To(BeNil())
	})

	It("AMQP NewConsumer should requeue the message to the queue with annotations", func() {

		qName := generateNameWithDateTime("AMQP NewConsumer should requeue the message to the queue with annotations")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		queue, err := connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
			Name: qName,
		})
		Expect(err).To(BeNil())
		Expect(queue).NotTo(BeNil())
		publishMessages(qName, 1)
		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		Expect(consumer).NotTo(BeNil())
		Expect(consumer).To(BeAssignableToTypeOf(&Consumer{}))
		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(dc.Message()).NotTo(BeNil())
		myAnnotations := amqp.Annotations{
			"x-key1": "value1",
			"x-key2": "value2",
		}
		Expect(dc.RequeueWithAnnotations(context.Background(), myAnnotations)).To(BeNil())
		dcWithAnnotation, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(dcWithAnnotation.Message().Annotations["x-key1"]).To(Equal("value1"))
		Expect(dcWithAnnotation.Message().Annotations["x-key2"]).To(Equal("value2"))
		Expect(consumer.Close(context.Background())).To(BeNil())
		Expect(err).To(BeNil())
		nMessages, err := connection.Management().PurgeQueue(context.Background(), qName)
		Expect(err).To(BeNil())
		Expect(nMessages).To(Equal(1))
		Expect(connection.Management().DeleteQueue(context.Background(), qName)).To(BeNil())
		Expect(connection.Close(context.Background())).To(BeNil())
	})

	It("AMQP NewConsumer should accept consumer priority", func() {
		qName := generateNameWithDateTime("AMQP NewConsumer should accept consumer priority")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())

		ver, _ := connection.Properties()["version"].(string)
		if !isVersionGreaterOrEqual(extractVersion(ver), "4.3.0") {
			Skip("requires RabbitMQ 4.3+ for consumer priority")
		}

		queue, err := connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
			Name: qName,
		})
		Expect(err).To(BeNil())
		Expect(queue).NotTo(BeNil())

		consumer, err := connection.NewConsumer(context.Background(), qName, &ConsumerOptions{
			Priority: &Priority{Value: 10},
		})

		Expect(err).To(BeNil())
		Expect(consumer).NotTo(BeNil())

		Expect(consumer.Close(context.Background())).To(BeNil())
		Expect(connection.Management().DeleteQueue(context.Background(), qName)).To(BeNil())
		Expect(connection.Close(context.Background())).To(BeNil())
	})

	It("AMQP NewConsumer should discard the message to the queue with and without annotations", func() {
		// TODO: Implement this test with a dead letter queue to test the discard feature
		qName := generateNameWithDateTime("AMQP NewConsumer should discard the message to the queue with and without annotations")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		queue, err := connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
			Name: qName,
		})
		Expect(err).To(BeNil())
		Expect(queue).NotTo(BeNil())
		publishMessages(qName, 2)
		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		Expect(consumer).NotTo(BeNil())
		Expect(consumer).To(BeAssignableToTypeOf(&Consumer{}))
		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(dc.Message()).NotTo(BeNil())
		myAnnotations := amqp.Annotations{
			"x-key1": "value1",
			"x-key2": "value2",
		}
		Expect(dc.DiscardWithAnnotations(context.Background(), myAnnotations)).To(BeNil())
		dc, err = consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(dc.Message()).NotTo(BeNil())
		Expect(dc.Discard(context.Background(), &amqp.Error{
			Condition:   "my error",
			Description: "my error description",
			Info:        nil,
		})).To(BeNil())
		nMessages, err := connection.Management().PurgeQueue(context.Background(), qName)
		Expect(err).To(BeNil())
		Expect(nMessages).To(Equal(0))
		Expect(consumer.Close(context.Background())).To(BeNil())
		Expect(connection.Management().DeleteQueue(context.Background(), qName)).To(BeNil())
		Expect(connection.Close(context.Background())).To(BeNil())
	})

})

var _ = Describe("Consumer priority behavior", func() {
	It("delivers messages to the higher priority consumer while it has credit", func() {
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = connection.Close(context.Background()) })

		ver, _ := connection.Properties()["version"].(string)
		if !isVersionGreaterOrEqual(extractVersion(ver), "4.3.0") {
			Skip("requires RabbitMQ 4.3+ for consumer priority")
		}

		qName := generateNameWithDateTime("consumer priority delivers to higher priority first")
		_, err = connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{Name: qName})
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = connection.Management().DeleteQueue(context.Background(), qName) })

		highPriority, err := connection.NewConsumer(context.Background(), qName, &ConsumerOptions{
			SettleStrategy: ExplicitSettle,
			Priority:       &Priority{Value: 10},
		})
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = highPriority.Close(context.Background()) })

		lowPriority, err := connection.NewConsumer(context.Background(), qName, &ConsumerOptions{
			SettleStrategy: ExplicitSettle,
			Priority:       &Priority{Value: 1},
		})
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = lowPriority.Close(context.Background()) })

		const messageCount = 20
		publishMessages(qName, messageCount)

		// The higher priority consumer has full credit throughout, so the broker
		// must deliver every message to it before the lower priority consumer sees any.
		for i := 0; i < messageCount; i++ {
			dc, err := highPriority.Receive(context.Background())
			Expect(err).To(BeNil())
			Expect(dc.Accept(context.Background())).To(BeNil())
		}

		lowCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		DeferCleanup(cancel)
		_, err = lowPriority.Receive(lowCtx)
		Expect(err).To(MatchError(context.DeadlineExceeded))
	})

	It("falls back to the lower priority consumer once the higher priority consumer runs out of credit", func() {
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = connection.Close(context.Background()) })

		ver, _ := connection.Properties()["version"].(string)
		if !isVersionGreaterOrEqual(extractVersion(ver), "4.3.0") {
			Skip("requires RabbitMQ 4.3+ for consumer priority")
		}

		qName := generateNameWithDateTime("consumer priority falls back to lower priority")
		_, err = connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{Name: qName})
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = connection.Management().DeleteQueue(context.Background(), qName) })

		// InitialCredits -1 means manual credit control, see the "Consumer pause and unpause" tests.
		highPriority, err := connection.NewConsumer(context.Background(), qName, &ConsumerOptions{
			SettleStrategy: ExplicitSettle,
			InitialCredits: -1,
			Priority:       &Priority{Value: 10},
		})
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = highPriority.Close(context.Background()) })

		lowPriority, err := connection.NewConsumer(context.Background(), qName, &ConsumerOptions{
			SettleStrategy: ExplicitSettle,
			InitialCredits: -1,
			Priority:       &Priority{Value: 1},
		})
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = lowPriority.Close(context.Background()) })

		const highShare = 5
		const lowShare = 5
		Expect(highPriority.receiver.Load().IssueCredit(uint32(highShare))).To(BeNil())
		Expect(lowPriority.receiver.Load().IssueCredit(uint32(lowShare))).To(BeNil())

		publishMessages(qName, highShare+lowShare)

		// The higher priority consumer consumes exactly its share of credit ...
		for i := 0; i < highShare; i++ {
			dc, err := highPriority.Receive(context.Background())
			Expect(err).To(BeNil())
			Expect(dc.Accept(context.Background())).To(BeNil())
		}

		// ... and once it has no credit left, it must not receive anything else.
		highCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		DeferCleanup(cancel)
		_, err = highPriority.Receive(highCtx)
		Expect(err).To(MatchError(context.DeadlineExceeded))

		// The broker falls back to the lower priority consumer for the remaining messages.
		for i := 0; i < lowShare; i++ {
			dc, err := lowPriority.Receive(context.Background())
			Expect(err).To(BeNil())
			Expect(dc.Accept(context.Background())).To(BeNil())
		}
	})
})

var _ = Describe("Consumer pause and unpause", func() {
	It("pauses and unpauses the consumer", func(ctx SpecContext) {
		// setup
		qName := CurrentSpecReport().LeafNodeText
		c, err := declareQueueAndConnection(qName)
		Expect(err).ToNot(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_ = c.Close(ctx)
		})

		publishMessages(qName, 1)
		consumer, err := c.NewConsumer(ctx, qName, &ConsumerOptions{InitialCredits: -1})
		Expect(err).ToNot(HaveOccurred())
		Expect(consumer.receiver.Load().IssueCredit(1)).To(Succeed())

		By("receiving a message when unpaused")

		dc, err := consumer.Receive(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(dc.Accept(ctx)).To(Succeed())

		By("not receiving any new messages after pausing")
		Expect(consumer.pause(ctx)).To(Succeed())
		Eventually(consumer.isPausedOrPausing).Should(BeTrue(), "expected consumer to be paused or pausing")
		publishMessages(qName, 10)
		// have to assert again because pause may enocunter an error and not complete the pause operation
		Eventually(consumer.isPausedOrPausing).Should(BeTrue(), "expected consumer to be paused")

		rCtx, rCancel := context.WithTimeout(ctx, 200*time.Millisecond)
		DeferCleanup(rCancel)
		_, err = consumer.Receive(rCtx)
		Expect(err).To(MatchError(context.DeadlineExceeded))

		By("receiving a new message after unpausing")
		Expect(consumer.unpause(10)).To(Succeed())
		Eventually(consumer.isPausedOrPausing).Should(BeFalse(), "expected consumer to be unpaused")

		for i := 0; i < 10; i++ {
			dc, err = consumer.Receive(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(dc.Accept(ctx)).To(Succeed())
		}
	}, SpecTimeout(time.Second*10))
})

var _ = Describe("Consumer manual credit", func() {
	It("IssueCredits controls how many messages are delivered", func(ctx SpecContext) {
		qName := CurrentSpecReport().LeafNodeText
		c, err := declareQueueAndConnection(qName)
		Expect(err).ToNot(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { _ = c.Close(ctx) })

		publishMessages(qName, 5)
		consumer, err := c.NewConsumer(ctx, qName, &ConsumerOptions{InitialCredits: -1})
		Expect(err).ToNot(HaveOccurred())

		By("not receiving without credit")
		rCtx, rCancel := context.WithTimeout(ctx, 300*time.Millisecond)
		DeferCleanup(rCancel)
		_, err = consumer.Receive(rCtx)
		Expect(err).To(MatchError(context.DeadlineExceeded))

		By("receiving exactly the issued credit")
		Expect(consumer.IssueCredits(2)).To(Succeed())
		for i := 0; i < 2; i++ {
			dc, err := consumer.Receive(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(dc.Accept(ctx)).To(Succeed())
		}
	}, SpecTimeout(time.Second*10))

	It("Pause and Unpause work in manual credit mode", func(ctx SpecContext) {
		qName := CurrentSpecReport().LeafNodeText
		c, err := declareQueueAndConnection(qName)
		Expect(err).ToNot(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { _ = c.Close(ctx) })

		consumer, err := c.NewConsumer(ctx, qName, &ConsumerOptions{InitialCredits: -1})
		Expect(err).ToNot(HaveOccurred())
		Expect(consumer.IssueCredits(1)).To(Succeed())
		Expect(consumer.Pause(ctx)).To(Succeed())
		publishMessages(qName, 3)

		rCtx, rCancel := context.WithTimeout(ctx, 300*time.Millisecond)
		DeferCleanup(rCancel)
		_, err = consumer.Receive(rCtx)
		Expect(err).To(MatchError(context.DeadlineExceeded))

		Expect(consumer.Unpause(3)).To(Succeed())
		for i := 0; i < 3; i++ {
			dc, err := consumer.Receive(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(dc.Accept(ctx)).To(Succeed())
		}
	}, SpecTimeout(time.Second*10))

	It("returns ErrManualCreditRequired with automatic credit", func(ctx SpecContext) {
		qName := CurrentSpecReport().LeafNodeText
		c, err := declareQueueAndConnection(qName)
		Expect(err).ToNot(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { _ = c.Close(ctx) })

		consumer, err := c.NewConsumer(ctx, qName, &ConsumerOptions{InitialCredits: 10})
		Expect(err).ToNot(HaveOccurred())
		Expect(consumer.IssueCredits(1)).To(MatchError(ErrManualCreditRequired))
		Expect(consumer.Pause(ctx)).To(MatchError(ErrManualCreditRequired))
		Expect(consumer.Unpause(1)).To(MatchError(ErrManualCreditRequired))
	}, SpecTimeout(time.Second*10))
})

var _ = Describe("Consumer direct reply to", func() {
	It("Queue address should be the same passed by the user", func() {
		qName := generateNameWithDateTime("Queue address should be the same passed by the user")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		queue, err := connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
			Name: qName,
		})
		Expect(err).To(BeNil())
		Expect(queue).NotTo(BeNil())

		consumer, err := connection.NewConsumer(context.Background(), qName, &ConsumerOptions{})
		Expect(err).To(BeNil())
		Expect(consumer).NotTo(BeNil())
		q := &QueueAddress{Queue: qName}
		r, e := q.toAddress()
		Expect(e).To(BeNil())
		qc, err := consumer.GetQueue()
		Expect(err).To(BeNil())
		Expect(qc).To(Equal(qName))

		qResult := &QueueAddress{Queue: qName}
		rqResultName, e := qResult.toAddress()
		Expect(e).To(BeNil())

		Expect(r).To(Equal(rqResultName))
		Expect(consumer.Close(context.Background())).To(BeNil())
		Expect(connection.Management().DeleteQueue(context.Background(), qName)).To(BeNil())
		Expect(connection.Close(context.Background())).To(BeNil())
	})

	It("Queue address should be the dynamic name containing amq.rabbitmq.reply-to", func() {

		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())

		consumer, err := connection.NewConsumer(context.Background(), "", &ConsumerOptions{
			SettleStrategy: DirectReplyTo,
		})
		Expect(err).To(BeNil())
		Expect(consumer).NotTo(BeNil())
		addr, err := consumer.GetQueue()
		Expect(err).To(BeNil())
		Expect(addr).NotTo(ContainSubstring("/queues/"))
		Expect(addr).To(ContainSubstring("amq.rabbitmq.reply-to"))
		Expect(consumer.Close(context.Background())).To(BeNil())
		Expect(connection.Close(context.Background())).To(BeNil())
	})

	It("Validate consumer queues with special characters", func() {
		type ExpectedQueuesAndDestination struct {
			Queue   string
			Address string
		}
		e := []ExpectedQueuesAndDestination{
			{"queue with spaces", "/queues/queue%20with%20spaces"},
			{"queue+with+plus", "/queues/queue%2Bwith%2Bplus"},
			{"特殊字符", "/queues/%E7%89%B9%E6%AE%8A%E5%AD%97%E7%AC%A6"},
			{"myQueue", "/queues/myQueue"},
			{"queue/with/slash", "/queues/queue%2Fwith%2Fslash"},
			{"queue?with?question", "/queues/queue%3Fwith%3Fquestion"},
			{"emoji😊queue", "/queues/emoji%F0%9F%98%8Aqueue"},
			{"!@#$%^&*()", "/queues/%21%40%23%24%25%5E%26%2A%28%29"},
		}
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		for i := range e {
			queue, err := connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
				Name: e[i].Queue,
			})
			Expect(err).To(BeNil())
			Expect(queue).NotTo(BeNil())

			consumer, err := connection.NewConsumer(context.Background(), e[i].Queue, nil)
			Expect(err).To(BeNil())
			Expect(consumer).NotTo(BeNil())
			qc, err := consumer.GetQueue()
			Expect(err).To(BeNil())
			Expect(qc).To(Equal(e[i].Queue))
			Expect(consumer.Close(context.Background())).To(BeNil())
			Expect(consumer.destinationAdd).To(Equal(e[i].Address))
			Expect(connection.Management().DeleteQueue(context.Background(), e[i].Queue)).To(BeNil())
		}
		Expect(connection.Close(context.Background())).To(BeNil())

	})

})

var _ = Describe("Consumer pre-settled", func() {
	It("should consume messages in pre-settled mode and throw error on settlement methods", func() {
		qName := generateNameWithDateTime("Consumer pre-settled should consume messages in pre-settled mode")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() {
			_ = connection.Management().DeleteQueue(context.Background(), qName)
			_ = connection.Close(context.Background())
		})

		queue, err := connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
			Name: qName,
		})
		Expect(err).To(BeNil())
		Expect(queue).NotTo(BeNil())

		// Publish messages
		messageCount := 100
		initialCredits := int32(messageCount / 10)
		publisher, err := connection.NewPublisher(context.Background(), &QueueAddress{Queue: qName}, nil)
		Expect(err).To(BeNil())
		for i := 0; i < messageCount; i++ {
			msg := &amqp.Message{
				Data: [][]byte{[]byte(fmt.Sprintf("message-%d", i))},
			}
			_, err = publisher.Publish(context.Background(), msg)
			Expect(err).To(BeNil())
		}

		// Create consumer with pre-settled enabled
		consumer, err := connection.NewConsumer(context.Background(), qName, &ConsumerOptions{
			InitialCredits: initialCredits,
			SettleStrategy: PreSettled,
		})
		Expect(err).To(BeNil())
		Expect(consumer).NotTo(BeNil())
		DeferCleanup(func() {
			_ = consumer.Close(context.Background())
		})

		// Receive all messages
		for i := 0; i < messageCount; i++ {
			dc, err := consumer.Receive(context.Background())
			Expect(err).To(BeNil())
			Expect(dc.Message()).NotTo(BeNil())
			Expect(string(dc.Message().Data[0])).To(Equal(fmt.Sprintf("message-%d", i)))

			// Try to call Accept() and verify it throws an error
			err = dc.Accept(context.Background())
			Expect(err).NotTo(BeNil())
			Expect(err.Error()).To(ContainSubstring("auto-settle on, message is already disposed"))
		}

		// Verify queue is empty (messages were consumed)
		queueInfo, err := connection.Management().QueueInfo(context.Background(), qName)
		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.messageCount).To(Equal(uint64(0)))
	})
})

var _ = Describe("Quorum single-active-consumer link state", func() {
	It("notifies standby then promotion when the active consumer closes", func() {
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		ver, _ := connection.Properties()["version"].(string)
		if !isVersionGreaterOrEqual(extractVersion(ver), "4.3.0") {
			Skip("requires RabbitMQ 4.3+ for quorum SAC FLOW link-state")
		}
		qName := generateNameWithDateTime("qq_sac_flow")
		DeferCleanup(func() {
			_ = connection.Management().DeleteQueue(context.Background(), qName)
			_ = connection.Close(context.Background())
		})

		_, err = connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
			Name:                 qName,
			SingleActiveConsumer: true,
		})
		Expect(err).To(BeNil())

		c1, err := connection.NewConsumer(context.Background(), qName, &ConsumerOptions{SettleStrategy: ExplicitSettle})
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = c1.Close(context.Background()) })

		var mu sync.Mutex
		var c2States []bool
		c2, err := connection.NewConsumer(context.Background(), qName, &ConsumerOptions{
			SettleStrategy: ExplicitSettle,
			SingleActiveConsumerStateChanged: func(_ *Consumer, active bool) {
				mu.Lock()
				c2States = append(c2States, active)
				mu.Unlock()
			},
		})
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = c2.Close(context.Background()) })

		Eventually(func() bool {
			mu.Lock()
			defer mu.Unlock()
			for _, s := range c2States {
				if !s {
					return true
				}
			}
			return false
		}).WithTimeout(5 * time.Second).WithPolling(50 * time.Millisecond).Should(BeTrue())

		Expect(c1.Close(context.Background())).To(BeNil())

		Eventually(func() bool {
			mu.Lock()
			defer mu.Unlock()
			seenStandby := false
			for _, s := range c2States {
				if !s {
					seenStandby = true
				}
				if seenStandby && s {
					return true
				}
			}
			return false
		}).WithTimeout(5 * time.Second).WithPolling(50 * time.Millisecond).Should(BeTrue())
	})

	It("rejects DirectReplyTo when a SAC handler is configured", func() {
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = connection.Close(context.Background()) })
		_, err = connection.NewConsumer(context.Background(), "ignored", &ConsumerOptions{
			SettleStrategy:                   DirectReplyTo,
			SingleActiveConsumerStateChanged: func(*Consumer, bool) {},
		})
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("DirectReplyTo"))
	})
})

var _ = Describe("PreSettledDeliveryContext new settlement methods", func() {
	It("RequeueWithAnnotationsAndDeliveryFailed returns ErrPreSettledMessageDisposed for deliveryFailed=true", func() {
		dc := &PreSettledDeliveryContext{message: &amqp.Message{}}
		err := dc.RequeueWithAnnotationsAndDeliveryFailed(context.Background(), nil, true)
		Expect(err).To(MatchError(ErrPreSettledMessageDisposed))
	})

	It("RequeueWithAnnotationsAndDeliveryFailed returns ErrPreSettledMessageDisposed for deliveryFailed=false", func() {
		dc := &PreSettledDeliveryContext{message: &amqp.Message{}}
		err := dc.RequeueWithAnnotationsAndDeliveryFailed(context.Background(), nil, false)
		Expect(err).To(MatchError(ErrPreSettledMessageDisposed))
	})

	It("RequeueWithAnnotationsAndDeliveryFailed returns ErrPreSettledMessageDisposed when annotations are provided", func() {
		dc := &PreSettledDeliveryContext{message: &amqp.Message{}}
		err := dc.RequeueWithAnnotationsAndDeliveryFailed(context.Background(), amqp.Annotations{"x-key": "val"}, true)
		Expect(err).To(MatchError(ErrPreSettledMessageDisposed))
	})

	It("DelayRetry does not panic for deliveryFailed=true", func() {
		dc := &PreSettledDeliveryContext{message: &amqp.Message{}}
		Expect(func() {
			Expect(dc.DelayRetry(context.Background(), 5*time.Second, true)).To(BeAssignableToTypeOf(ErrPreSettledMessageDisposed))
		}).NotTo(Panic())
	})

	It("DelayRetry does not panic for deliveryFailed=false", func() {
		dc := &PreSettledDeliveryContext{message: &amqp.Message{}}
		Expect(func() {
			Expect(dc.DelayRetry(context.Background(), 5*time.Second, false)).To(BeAssignableToTypeOf(ErrPreSettledMessageDisposed))
		}).NotTo(Panic())
	})
})

var _ = Describe("DeliveryContext RequeueWithAnnotationsAndDeliveryFailed", func() {
	It("should requeue the message with annotations and deliveryFailed=false", func() {
		qName := generateNameWithDateTime("requeue with annotations deliveryFailed false")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() {
			_ = connection.Management().DeleteQueue(context.Background(), qName)
			_ = connection.Close(context.Background())
		})

		_, err = connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{Name: qName})
		Expect(err).To(BeNil())
		publishMessages(qName, 1)

		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = consumer.Close(context.Background()) })

		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(dc.RequeueWithAnnotationsAndDeliveryFailed(context.Background(),
			amqp.Annotations{"x-opt-my-key": "my-value"}, false)).To(BeNil())

		redelivered, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(redelivered.Message().Annotations["x-opt-my-key"]).To(Equal("my-value"))
		Expect(redelivered.Accept(context.Background())).To(BeNil())
	})

	It("should requeue the message with annotations and deliveryFailed=true", func() {
		qName := generateNameWithDateTime("requeue with annotations deliveryFailed true")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() {
			_ = connection.Management().DeleteQueue(context.Background(), qName)
			_ = connection.Close(context.Background())
		})

		_, err = connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{Name: qName})
		Expect(err).To(BeNil())
		publishMessages(qName, 1)

		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = consumer.Close(context.Background()) })

		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(dc.RequeueWithAnnotationsAndDeliveryFailed(context.Background(),
			amqp.Annotations{"x-opt-my-key": "my-value-failed"}, true)).To(BeNil())

		redelivered, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(redelivered.Message().Annotations["x-opt-my-key"]).To(Equal("my-value-failed"))
		Expect(redelivered.Accept(context.Background())).To(BeNil())
	})

	It("should requeue the message with nil annotations", func() {
		qName := generateNameWithDateTime("requeue with nil annotations")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() {
			_ = connection.Management().DeleteQueue(context.Background(), qName)
			_ = connection.Close(context.Background())
		})

		_, err = connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{Name: qName})
		Expect(err).To(BeNil())
		publishMessages(qName, 1)

		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = consumer.Close(context.Background()) })

		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(dc.RequeueWithAnnotationsAndDeliveryFailed(context.Background(), nil, false)).To(BeNil())

		redelivered, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		Expect(redelivered.Accept(context.Background())).To(BeNil())

		nMessages, err := connection.Management().PurgeQueue(context.Background(), qName)
		Expect(err).To(BeNil())
		Expect(nMessages).To(Equal(0))
	})
})

var _ = Describe("DeliveryContext DelayRetry", func() {
	It("should requeue the message and make it available for redelivery", func() {
		qName := generateNameWithDateTime("DelayRetry requeues message")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() {
			_ = connection.Management().DeleteQueue(context.Background(), qName)
			_ = connection.Close(context.Background())
		})

		_, err = connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{
			Name: qName,
		})
		Expect(err).To(BeNil())
		publishMessages(qName, 1)

		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = consumer.Close(context.Background()) })

		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		startTime := time.Now()
		Expect(dc.DelayRetry(context.Background(), 500*time.Millisecond, true)).To(BeNil())
		// the message should expect to be received after 500 ms
		// The message must be redelivered after the delay elapses.
		receiveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		DeferCleanup(cancel)
		redelivered, err := consumer.Receive(receiveCtx)
		Expect(err).To(BeNil())
		Expect(time.Since(startTime)).To(BeNumerically(">=", 480*time.Millisecond))
		Expect(redelivered.Accept(context.Background())).To(BeNil())

		nMessages, err := connection.Management().PurgeQueue(context.Background(), qName)
		Expect(err).To(BeNil())
		Expect(nMessages).To(Equal(0))
	})

	It("should requeue the message with deliveryFailed=true", func() {
		qName := generateNameWithDateTime("DelayRetry deliveryFailed true")
		connection, err := Dial(context.Background(), "amqp://", nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() {
			_ = connection.Management().DeleteQueue(context.Background(), qName)
			_ = connection.Close(context.Background())
		})

		_, err = connection.Management().DeclareQueue(context.Background(), &QuorumQueueSpecification{Name: qName})
		Expect(err).To(BeNil())
		publishMessages(qName, 1)

		consumer, err := connection.NewConsumer(context.Background(), qName, nil)
		Expect(err).To(BeNil())
		DeferCleanup(func() { _ = consumer.Close(context.Background()) })

		dc, err := consumer.Receive(context.Background())
		Expect(err).To(BeNil())
		startTime := time.Now()
		Expect(dc.DelayRetry(context.Background(), 500*time.Millisecond, true)).To(BeNil())

		receiveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		DeferCleanup(cancel)
		redelivered, err := consumer.Receive(receiveCtx)
		Expect(err).To(BeNil())
		Expect(redelivered.Accept(context.Background())).To(BeNil())
		Expect(time.Since(startTime)).To(BeNumerically(">=", 480*time.Millisecond))

		nMessages, err := connection.Management().PurgeQueue(context.Background(), qName)
		Expect(err).To(BeNil())
		Expect(nMessages).To(Equal(0))
	})
})

var _ = Describe("streamOffsetFromAnnotation", func() {
	DescribeTable("decodes stream offset annotations",
		func(v any, want int64, wantOK bool) {
			got, ok := streamOffsetFromAnnotation(v)
			Expect(ok).To(Equal(wantOK))
			Expect(got).To(Equal(want))
		},
		Entry("int64", int64(42), int64(42), true),
		Entry("int32", int32(7), int64(7), true),
		Entry("uint64", uint64(99), int64(99), true),
		Entry("uint64 overflow", uint64(1<<63), int64(0), false),
		Entry("string", "nope", int64(0), false),
		Entry("nil", nil, int64(0), false),
	)
})

var _ = Describe("rabbitmqActiveFromLinkState", func() {
	DescribeTable("decodes rabbitmq:active values",
		func(v any, want bool, wantOK bool) {
			got, ok := rabbitmqActiveFromLinkState(v)
			Expect(ok).To(Equal(wantOK))
			Expect(got).To(Equal(want))
		},
		Entry("bool true", true, true, true),
		Entry("bool false", false, false, true),
		Entry("int64 non-zero", int64(1), true, true),
		Entry("int64 zero", int64(0), false, true),
		Entry("uint8", uint8(2), true, true),
		Entry("float64", float64(1), true, true),
		Entry("string", "x", false, false),
	)
})
