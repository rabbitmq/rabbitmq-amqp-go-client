// RabbitMQ AMQP 1.0 Go Client: https://github.com/rabbitmq/rabbitmq-amqp-go-client
// RabbitMQ AMQP 1.0 documentation: https://www.rabbitmq.com/docs/amqp
// This example shows how to control the link credit of a consumer manually.
// With InitialCredits: -1 the consumer receives nothing until Consumer.IssueCredits is called,
// so the application decides how many deliveries the broker may send.
// Here credit is granted only while the bytes held (received but not yet settled) are under a cap.
// Consumer.Pause and Consumer.Unpause are available in the same mode.
// Note: after an automatic recovery the new link starts with no credit, the application must call IssueCredits again.
// Example path:https://github.com/rabbitmq/rabbitmq-amqp-go-client/tree/main/docs/examples/manual_credit/manual_credit.go
package main

import (
	"context"
	"fmt"
	"time"

	rmq "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
)

const (
	queueName    = "manual-credit-queue"
	maxHeldBytes = 1024 // cap on the bytes held between Receive and settlement
)

func main() {
	rmq.Info("Manual credit example with AMQP Go AMQP 1.0 Client")

	env := rmq.NewEnvironment("amqp://guest:guest@localhost:5672/", nil)
	conn, err := env.NewConnection(context.TODO())
	if err != nil {
		rmq.Error("Error opening connection", err)
		return
	}

	_, err = conn.Management().DeclareQueue(context.TODO(), &rmq.QuorumQueueSpecification{Name: queueName})
	if err != nil {
		rmq.Error("Error declaring queue", err)
		return
	}

	publisher, err := conn.NewPublisher(context.TODO(), &rmq.QueueAddress{Queue: queueName}, nil)
	if err != nil {
		rmq.Error("Error creating publisher", err)
		return
	}
	for i := 0; i < 20; i++ {
		_, err = publisher.Publish(context.TODO(), rmq.NewMessage([]byte(fmt.Sprintf("message %02d: %0200d", i, 0))))
		if err != nil {
			rmq.Error("Error publishing", err)
			return
		}
	}

	// InitialCredits: -1 enables manual credit.
	consumer, err := conn.NewConsumer(context.TODO(), queueName, &rmq.ConsumerOptions{InitialCredits: -1})
	if err != nil {
		rmq.Error("Error creating consumer", err)
		return
	}

	// grant the first credit: nothing is delivered before this call.
	if err = consumer.IssueCredits(1); err != nil {
		rmq.Error("Error issuing credits", err)
		return
	}

	held := 0
	for i := 0; i < 20; i++ {
		dc, err := consumer.Receive(context.TODO())
		if err != nil {
			rmq.Error("Error receiving", err)
			return
		}
		size := len(dc.Message().GetData())
		held += size
		rmq.Info("[Consumer]", "received bytes", size, "held", held)

		// simulate processing, then settle: the bytes are not held anymore.
		time.Sleep(50 * time.Millisecond)
		if err = dc.Accept(context.TODO()); err != nil {
			rmq.Error("Error accepting", err)
			return
		}
		held -= size

		// grant more credit only while under the cap.
		if held < maxHeldBytes {
			if err = consumer.IssueCredits(1); err != nil {
				rmq.Error("Error issuing credits", err)
				return
			}
		}

		if i == 9 {
			// stop the flow for a while, then resume with a new credit.
			if err = consumer.Pause(context.TODO()); err != nil {
				rmq.Error("Error pausing", err)
				return
			}
			rmq.Info("[Consumer]", "status", "paused")
			time.Sleep(time.Second)
			if err = consumer.Unpause(1); err != nil {
				rmq.Error("Error unpausing", err)
				return
			}
			rmq.Info("[Consumer]", "status", "unpaused")
		}
	}

	_ = consumer.Close(context.TODO())
	_ = conn.Management().DeleteQueue(context.TODO(), queueName)
	_ = env.CloseConnections(context.TODO())
}
