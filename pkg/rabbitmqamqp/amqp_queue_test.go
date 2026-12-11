package rabbitmqamqp

import (
	"context"
	"strconv"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("AMQP Queue test ", func() {
	var connection *AmqpConnection
	var management *AmqpManagement
	BeforeEach(func() {
		conn, err := Dial(context.TODO(), "amqp://", nil)
		Expect(err).To(BeNil())
		connection = conn
		management = connection.Management()

	})

	AfterEach(func() {
		Expect(connection.Close(context.Background())).To(BeNil())
	})

	It("Purge of a missing queue should return an error and not panic", func() {
		Expect(func() {
			n, err := management.PurgeQueue(context.TODO(), generateName("purge-missing-queue"))
			Expect(err).To(HaveOccurred())
			Expect(n).To(BeZero())
		}).NotTo(Panic())
	})

	It("AMQP Queue Declare With Response and Get/Delete should succeed", func() {
		var queueName = generateName("AMQP Queue Declare With Response and Delete should succeed")
		queueInfo, err := management.DeclareQueue(context.TODO(), &QuorumQueueSpecification{
			Name: queueName,
		})
		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.Name()).To(Equal(queueName))
		Expect(queueInfo.IsDurable()).To(BeTrue())
		Expect(queueInfo.IsAutoDelete()).To(BeFalse())
		Expect(queueInfo.IsExclusive()).To(BeFalse())
		Expect(queueInfo.Type()).To(Equal(Quorum))

		// validate GET (query queue info)
		queueInfoReceived, err := management.QueueInfo(context.TODO(), queueName)
		Expect(err).To(BeNil())
		Expect(queueInfoReceived).To(Equal(queueInfo))

		err = management.DeleteQueue(context.TODO(), queueName)
		Expect(err).To(BeNil())
	})

	It("AMQP Queue Declare With Parameters and Get/Delete should succeed", func() {
		var queueName = generateName("AMQP Queue Declare With Parameters and Delete should succeed")
		queueInfo, err := management.DeclareQueue(context.TODO(), &ClassicQueueSpecification{
			Name:                 queueName,
			IsAutoDelete:         true,
			IsExclusive:          true,
			AutoExpire:           1000,
			MessageTTL:           1000,
			OverflowStrategy:     &DropHeadOverflowStrategy{},
			SingleActiveConsumer: true,
			DeadLetterExchange:   "dead-letter-exchange",
			DeadLetterRoutingKey: "dead-letter-routing-key",
			MaxLength:            9_000,
			MaxLengthBytes:       CapacityGB(1),
			MaxPriority:          2,
			LeaderLocator:        &BalancedLeaderLocator{},
			Arguments: map[string]any{
				"foo": "bar",
			},
		})

		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.Name()).To(Equal(queueName))
		Expect(queueInfo.IsDurable()).To(BeTrue())
		Expect(queueInfo.IsAutoDelete()).To(BeTrue())
		Expect(queueInfo.IsExclusive()).To(BeTrue())
		Expect(queueInfo.Type()).To(Equal(Classic))
		Expect(queueInfo.messageCount).To(BeZero())
		Expect(queueInfo.consumerCount).To(BeZero())
		Expect(queueInfo.Leader()).To(ContainSubstring("rabbit"))
		Expect(len(queueInfo.Members())).To(BeNumerically(">", 0))

		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-dead-letter-exchange", "dead-letter-exchange"))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-dead-letter-routing-key", "dead-letter-routing-key"))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-max-length-bytes", int64(1000000000)))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-max-length", int64(9000)))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-message-ttl", int64(1000)))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-single-active-consumer", true))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-overflow", "drop-head"))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-expires", int64(1000)))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-max-priority", int64(2)))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-queue-leader-locator", "random"))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("foo", "bar"))

		// validate GET (query queue info)
		queueInfoReceived, err := management.QueueInfo(context.TODO(), queueName)
		Expect(err).To(BeNil())
		Expect(queueInfoReceived).To(Equal(queueInfo))

		err = management.DeleteQueue(context.TODO(), queueName)
		Expect(err).To(BeNil())

	})

	It("AMQP Queue Declare with non-int64 integer arguments should succeed", func() {
		queueName := generateName("AMQP Queue Declare with non-int64 integer arguments should succeed")
		queueInfo, err := management.DeclareQueue(context.TODO(), &ClassicQueueSpecification{
			Name: queueName,
			Arguments: map[string]any{
				"x-max-length":       10,
				"x-max-length-bytes": int32(1000),
				"x-max-priority":     uint8(2),
			},
		})
		Expect(err).To(BeNil())
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-max-length", int64(10)))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-max-length-bytes", int32(1000)))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-max-priority", uint8(2)))

		Expect(management.DeleteQueue(context.TODO(), queueName)).To(BeNil())
	})

	It("AMQP Queue Declare with a negative non-int64 integer argument should fail", func() {
		queueName := generateName("AMQP Queue Declare with a negative non-int64 integer argument should fail")
		_, err := management.DeclareQueue(context.TODO(), &ClassicQueueSpecification{
			Name:      queueName,
			Arguments: map[string]any{"x-max-length": -1},
		})
		Expect(err).To(Equal(ErrPreconditionFailed))
	})

	It("AMQP Declare Quorum Queue and Get/Delete should succeed", func() {
		var queueName = generateName("AMQP Declare Quorum Queue and Delete should succeed")
		// Quorum queue will ignore Exclusive and AutoDelete settings
		// since they are not supported by quorum queues
		queueInfo, err := management.DeclareQueue(context.TODO(), &QuorumQueueSpecification{
			Name: queueName,
		})

		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.Name()).To(Equal(queueName))
		Expect(queueInfo.IsDurable()).To(BeTrue())
		Expect(queueInfo.IsAutoDelete()).To(BeFalse())
		Expect(queueInfo.IsExclusive()).To(BeFalse())
		Expect(queueInfo.Type()).To(Equal(Quorum))
		// validate GET (query queue info)
		queueInfoReceived, err := management.QueueInfo(context.TODO(), queueName)
		Expect(err).To(BeNil())
		Expect(queueInfoReceived).To(Equal(queueInfo))

		err = management.DeleteQueue(context.TODO(), queueName)
		Expect(err).To(BeNil())

	})

	It("AMQP Declare Stream Queue and Get/Delete should succeed", func() {
		const queueName = "AMQP Declare Stream Queue and Delete should succeed"
		// Stream queue will ignore Exclusive and AutoDelete settings
		// since they are not supported by quorum queues

		queueInfo, err := management.DeclareQueue(context.TODO(), &ClassicQueueSpecification{
			Name:         queueName,
			IsAutoDelete: false,
			IsExclusive:  false})

		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.Name()).To(Equal(queueName))
		Expect(queueInfo.IsDurable()).To(BeTrue())
		Expect(queueInfo.IsAutoDelete()).To(BeFalse())
		Expect(queueInfo.IsExclusive()).To(BeFalse())
		Expect(queueInfo.Type()).To(Equal(Classic))
		// validate GET (query queue info)
		queueInfoReceived, err := management.QueueInfo(context.TODO(), queueName)
		Expect(err).To(BeNil())
		Expect(queueInfoReceived).To(Equal(queueInfo))

		err = management.DeleteQueue(context.TODO(), queueName)
		Expect(err).To(BeNil())
	})

	It("AMQP Classic should return queue info ", func() {
		const queueName = "AMQP Classic should return queue info"
		qName := generateName(queueName)
		queueInfo, err := management.DeclareQueue(context.TODO(), &ClassicQueueSpecification{
			Name:           qName,
			MaxPriority:    32,
			MaxLengthBytes: CapacityGB(1),
			MaxLength:      CapacityKB(1024),
			IsAutoDelete:   false,
		})

		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.Name()).To(Equal(qName))
		Expect(queueInfo.IsDurable()).To(BeTrue())
		Expect(queueInfo.IsAutoDelete()).To(BeFalse())
		Expect(queueInfo.IsExclusive()).To(BeFalse())
		Expect(queueInfo.Type()).To(Equal(Classic))
		qInfoReceived, err := management.QueueInfo(context.TODO(), qName)
		Expect(err).To(BeNil())
		Expect(qInfoReceived).To(Equal(queueInfo))
		Expect(management.DeleteQueue(context.TODO(), qName))

	})

	It("AMQP Declare Queue should fail with Precondition fail", func() {
		// The first queue is declared as Classic, and it should succeed
		// The second queue is declared as Quorum, and it should fail since it is already declared as Classic
		// queueName := generateName("AMQP Declare Queue should fail with Precondition fail")
		queueName := "ab"
		_, err := management.DeclareQueue(context.TODO(), &ClassicQueueSpecification{
			Name: queueName,
		})
		Expect(err).To(BeNil())

		_, err = management.DeclareQueue(context.TODO(), &QuorumQueueSpecification{
			Name: queueName,
		})

		Expect(err).NotTo(BeNil())
		Expect(err).To(Equal(ErrPreconditionFailed))
		err = management.DeleteQueue(context.TODO(), queueName)
		Expect(err).To(BeNil())
	})

	It("AMQP Declare Queue should fail during validation", func() {
		queueName := generateName("AMQP Declare Queue should fail during validation")
		_, err := management.DeclareQueue(context.TODO(), &QuorumQueueSpecification{
			Name:           queueName,
			MaxLengthBytes: -1,
		})

		Expect(err).NotTo(BeNil())
		Expect(err).To(HaveOccurred())
	})

	It("AMQP Declare Queue should fail if queue specification is nil", func() {
		_, err := management.DeclareQueue(context.TODO(), nil)
		Expect(err).NotTo(BeNil())
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).Should(ContainSubstring("queue specification cannot be nil"))
	})

	It("AMQP Declare Queue should create client name queue", func() {
		queueInfo, err := management.DeclareQueue(context.TODO(), &AutoGeneratedQueueSpecification{
			IsAutoDelete: true,
			IsExclusive:  false,
		})
		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.Name()).To(ContainSubstring("client.gen-"))
		err = management.DeleteQueue(context.TODO(), queueInfo.Name())
		Expect(err).To(BeNil())
	})

	It("AMQP Purge Queue should succeed and return the number of messages purged", func() {
		queueName := generateName("AMQP Purge Queue should succeed and return the number of messages purged")
		queueInfo, err := management.DeclareQueue(context.TODO(), &QuorumQueueSpecification{
			Name: queueName,
		})
		Expect(err).To(BeNil())
		publishMessages(queueName, 10)
		purged, err := management.PurgeQueue(context.TODO(), queueInfo.Name())
		Expect(err).To(BeNil())
		Expect(purged).To(Equal(10))
		err = management.DeleteQueue(context.TODO(), queueName)
		Expect(err).To(BeNil())
	})

	It("AMQP GET on non-existing queue should return ErrDoesNotExist", func() {
		const queueName = "This queue does not exist"
		result, err := management.QueueInfo(context.TODO(), queueName)
		Expect(err).To(Equal(ErrDoesNotExist))
		Expect(result).To(BeNil())
	})

	It("should fail if declare a JMS queue in the open source RabbitMQ", func() {
		queueName := generateName("should fail if declare a JMS queue in the open source RabbitMQ")
		_, err := management.DeclareQueue(context.TODO(), &JMSQueueSpecification{
			Name: queueName,
		})
		Expect(err).NotTo(BeNil())
		Expect(err.Error()).To(ContainSubstring("JMSQueueSpecification is only supported on Tanzu RabbitMQ"))
	})

	It("should fail if declare a Delayed queue in the open source RabbitMQ", func() {
		queueName := generateName("should fail if declare a Delayed queue in the open source RabbitMQ")
		_, err := management.DeclareQueue(context.TODO(), &DelayedQueueSpecification{
			Name: queueName,
		})
		Expect(err).NotTo(BeNil())
		Expect(err.Error()).To(ContainSubstring("DelayedQueueSpecification is only supported on Tanzu RabbitMQ"))
	})

	It("AMQP Declare Quorum Queue with delayed retry should succeed on RabbitMQ 4.3+", func() {
		if !connection.featuresAvailable.is43rMore {
			Skip("Requires RabbitMQ 4.3 or later")
		}
		queueName := generateName("AMQP Declare Quorum Queue with delayed retry")
		queueInfo, err := management.DeclareQueue(context.TODO(), &QuorumQueueSpecification{
			Name:             queueName,
			DelayedRetryType: QuorumQueueDelayedRetryReturned,
			DelayedRetryMin:  2 * time.Second,
			DelayedRetryMax:  60 * time.Second,
		})
		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.Name()).To(Equal(queueName))
		Expect(queueInfo.Type()).To(Equal(Quorum))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-delayed-retry-type", "returned"))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-delayed-retry-min", int64(2000)))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-delayed-retry-max", int64(60000)))

		err = management.DeleteQueue(context.TODO(), queueName)
		Expect(err).To(BeNil())
	})

	It("AMQP Declare Quorum Queue with delayed retry should fail on RabbitMQ < 4.3", func() {
		if connection.featuresAvailable.is43rMore {
			Skip("Only fails on RabbitMQ < 4.3")
		}
		queueName := generateName("AMQP Declare Quorum Queue with delayed retry should fail")
		_, err := management.DeclareQueue(context.TODO(), &QuorumQueueSpecification{
			Name:             queueName,
			DelayedRetryType: QuorumQueueDelayedRetryReturned,
		})
		Expect(err).NotTo(BeNil())
		Expect(err.Error()).To(ContainSubstring("4.3"))
	})

	// default
	It("AMQP Declare Queue with DefaultQueueSpecification should succeed", func() {
		queueName := generateName("AMQP Declare Queue with DefaultQueueSpecification should succeed")
		queueInfo, err := management.DeclareQueue(context.TODO(), &DefaultQueueSpecification{
			Name:                 queueName,
			DeadLetterExchange:   "dead-letter-exchange",
			DeadLetterRoutingKey: "dead-letter-routing-key",
		})
		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.Name()).To(Equal(queueName))
		Expect(queueInfo.IsDurable()).To(BeTrue())
		Expect(queueInfo.IsAutoDelete()).To(BeFalse())
		Expect(queueInfo.IsExclusive()).To(BeFalse())
		Expect(queueInfo.arguments["x-dead-letter-exchange"]).To(Equal("dead-letter-exchange"))
		Expect(queueInfo.arguments["x-dead-letter-routing-key"]).To(Equal("dead-letter-routing-key"))
		// the default value for queue type is classic
		Expect(queueInfo.Type()).To(Equal(Classic))

		err = management.DeleteQueue(context.TODO(), queueName)
		Expect(err).To(BeNil())
	})
	It("AMQP Declare Queue with CustomQueueSpecification and queue type quorum should succeed", func() {
		queueName := generateName("AMQP Declare Queue with CustomQueueSpecification quorum")
		queueInfo, err := management.DeclareQueue(context.TODO(), &CustomQueueSpecification{
			Name:          queueName,
			QueueTypeName: "quorum",
		})
		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.Name()).To(Equal(queueName))
		Expect(queueInfo.IsDurable()).To(BeTrue())
		Expect(queueInfo.IsAutoDelete()).To(BeFalse())
		Expect(queueInfo.IsExclusive()).To(BeFalse())
		Expect(queueInfo.Type()).To(Equal(Quorum))

		queueInfoReceived, err := management.QueueInfo(context.TODO(), queueName)
		Expect(err).To(BeNil())
		Expect(queueInfoReceived).To(Equal(queueInfo))

		err = management.DeleteQueue(context.TODO(), queueName)
		Expect(err).To(BeNil())
	})

	It("AMQP Declare Queue with CustomQueueSpecification and queue type doesn't exist should fail", func() {
		queueName := generateName("AMQP Declare Queue with CustomQueueSpecification doesn't exist")
		_, err := management.DeclareQueue(context.TODO(), &CustomQueueSpecification{
			Name:          queueName,
			QueueTypeName: "Type doesn't exist",
		})
		Expect(err).NotTo(BeNil())
	})

	It("AMQP Declare Queue with CustomQueueSpecification and quorum type should pass arguments", func() {
		queueName := generateName("AMQP Declare Queue with CustomQueueSpecification quorum args")
		queueInfo, err := management.DeclareQueue(context.TODO(), &CustomQueueSpecification{
			Name:                 queueName,
			QueueTypeName:        "quorum",
			DeadLetterExchange:   "dead-letter-exchange",
			DeadLetterRoutingKey: "dead-letter-routing-key",
			MaxLength:            1000,
			MaxLengthBytes:       CapacityGB(1),
		})
		Expect(err).To(BeNil())
		Expect(queueInfo).NotTo(BeNil())
		Expect(queueInfo.Name()).To(Equal(queueName))
		Expect(queueInfo.Type()).To(Equal(Quorum))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-dead-letter-exchange", "dead-letter-exchange"))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-dead-letter-routing-key", "dead-letter-routing-key"))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-max-length", int64(1000)))
		Expect(queueInfo.Arguments()).To(HaveKeyWithValue("x-max-length-bytes", int64(1_000_000_000)))

		err = management.DeleteQueue(context.TODO(), queueName)
		Expect(err).To(BeNil())
	})
})

func publishMessages(queueName string, count int, args ...string) {
	conn, err := Dial(context.TODO(), "amqp://guest:guest@localhost", nil)
	Expect(err).To(BeNil())

	publisher, err := conn.NewPublisher(context.TODO(), &QueueAddress{Queue: queueName}, nil)
	Expect(err).To(BeNil())
	Expect(publisher).NotTo(BeNil())

	for i := 0; i < count; i++ {
		body := "Message #" + strconv.Itoa(i)
		if len(args) > 0 {
			body = args[0]
		}

		publishResult, err := publisher.Publish(context.TODO(), NewMessage([]byte(body)))
		Expect(err).To(BeNil())
		Expect(publishResult).NotTo(BeNil())
		Expect(publishResult.Outcome).To(Equal(&StateAccepted{}))
	}
	err = conn.Close(context.TODO())
	Expect(err).To(BeNil())

}
