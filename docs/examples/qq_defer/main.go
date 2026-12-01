// RabbitMQ AMQP 1.0 Go Client: https://github.com/rabbitmq/rabbitmq-amqp-go-client
// RabbitMQ AMQP 1.0 documentation: https://www.rabbitmq.com/docs/amqp
// This example demonstrates deferral tokens on a quorum queue (RabbitMQ 4.4+).
// DeliveryContext.Defer requeues a message after a delay and parks it under a token
// (x-opt-deferral-token). The token is readable on the redelivered message.
// DeliveryContext.DeferAt does the same with an absolute delivery time.
// This is an experimental API, subject to change.
//
// example path: https://github.com/rabbitmq/rabbitmq-amqp-go-client/tree/main/docs/examples/qq_defer/main.go

package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	rmq "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
)

func main() {
	queueName := "qq-defer-go-queue"

	rmq.Info("Quorum queue deferral token example")

	env := rmq.NewEnvironment("amqp://guest:guest@localhost:5672/", nil)
	amqpConnection, err := env.NewConnection(context.TODO())
	if err != nil {
		rmq.Error("Error opening connection", err)
		return
	}

	management := amqpConnection.Management()
	queueInfo, err := management.DeclareQueue(context.TODO(), &rmq.QuorumQueueSpecification{Name: queueName})
	if err != nil {
		rmq.Error("Error declaring queue", err)
		return
	}

	consumer, err := amqpConnection.NewConsumer(context.TODO(), queueName, nil)
	if err != nil {
		rmq.Error("Error creating consumer", err)
		return
	}

	publisher, err := amqpConnection.NewPublisher(context.TODO(), &rmq.QueueAddress{Queue: queueName}, nil)
	if err != nil {
		rmq.Error("Error creating publisher", err)
		return
	}
	if _, err = publisher.Publish(context.TODO(), rmq.NewMessage([]byte("my_message"))); err != nil {
		rmq.Error("Error publishing message", err)
		return
	}

	ctx, cancel := context.WithTimeout(context.TODO(), 30*time.Second)
	defer cancel()

	// First delivery: the order is not ready yet, defer it for 5 seconds under the token "order-42".
	deliveryContext, err := consumer.Receive(ctx)
	if err != nil {
		rmq.Error("Error receiving message", err)
		return
	}
	rmq.Info("[Consumer] First delivery, deferring in 5 seconds", "message", string(deliveryContext.Message().GetData()))

	err = deliveryContext.Defer(ctx, "order-42", 5*time.Second)
	switch {
	case errors.Is(err, rmq.ErrDeferralNotSupported):
		rmq.Error("Deferral tokens require RabbitMQ 4.4 or later", err)
		return
	case err != nil:
		rmq.Error("Error deferring message", err)
		return
	}

	// Second delivery: after the delay, the token is available in the message annotations.
	deliveryContext, err = consumer.Receive(ctx)
	if err != nil {
		rmq.Error("Error receiving deferred message", err)
		return
	}
	rmq.Info("[Consumer] Redelivered and Deferred again with DeferAt 5 seconds",
		"message", string(deliveryContext.Message().GetData()),
		"token", fmt.Sprint(deliveryContext.Message().Annotations["x-opt-deferral-token"]))

	// DeferAt takes an absolute delivery time instead of a delay.
	if err = deliveryContext.DeferAt(ctx, "order-42", time.Now().Add(5*time.Second)); err != nil {
		rmq.Error("Error deferring message", err)
		return
	}

	deliveryContext, err = consumer.Receive(ctx)
	if err != nil {
		rmq.Error("Error receiving deferred message", err)
		return
	}
	rmq.Info("[Consumer] Redelivered again, accepting", "token", fmt.Sprint(deliveryContext.Message().Annotations["x-opt-deferral-token"]))
	if err = deliveryContext.Accept(ctx); err != nil {
		rmq.Error("Error accepting message", err)
		return
	}

	_ = consumer.Close(context.TODO())
	_ = publisher.Close(context.TODO())
	if err = management.DeleteQueue(context.TODO(), queueInfo.Name()); err != nil {
		rmq.Error("Error deleting queue", err)
	}
	_ = env.CloseConnections(context.TODO())
	rmq.Info("AMQP connection closed")
}
