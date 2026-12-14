package rabbitmqamqp

import (
	"crypto/md5"
	"encoding/base64"
	"fmt"
	"strings"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/google/uuid"
)

// public consts

const AMQPS = "amqps"
const StreamFilterValue = "x-stream-filter-value"

// ClientVersion is the current version of this client library.
// It is bumped on every release, see CHANGELOG.md.
const ClientVersion = "1.10.1"

const (
	responseCode200       = 200
	responseCode201       = 201
	responseCode204       = 204
	responseCode404       = 404
	responseCode409       = 409
	commandPut            = "PUT"
	commandGet            = "GET"
	commandPost           = "POST"
	commandDelete         = "DELETE"
	commandReplyTo        = "$me"
	managementNodeAddress = "/management"
	linkPairName          = "management-link-pair"
	exchanges             = "exchanges"
	key                   = "key"
	queues                = "queues"
	bindings              = "bindings"
	authTokens            = "/auth/tokens"

	// rabbitmqConsumerTimeoutProperty is the AMQP 1.0 ATTACH link property key used to set
	// a per-consumer message-lock timeout (milliseconds) for quorum and JMS queues.
	// Requires RabbitMQ 4.3 or later.
	rabbitmqConsumerTimeoutProperty  = "rabbitmq:consumer-timeout"
	rabbitmqConsumerPriorityProperty = "rabbitmq:priority"
)

func validatePositive(label string, value int64) error {
	if value < 0 {
		return fmt.Errorf("value for %s must be positive, got %d", label, value)
	}
	return nil
}

func generateNameWithDefaultPrefix() string {
	return generateName("client.gen-")
}

// generateName generates a unique name with the given prefix
func generateName(prefix string) string {
	uid := uuid.New()
	md5obj := md5.New()
	md5obj.Write(uid[:]) // hash the 16 raw UUID bytes
	digest := md5obj.Sum(nil)
	result := base64.StdEncoding.EncodeToString(digest)
	result = strings.ReplaceAll(result, "+", "-")
	result = strings.ReplaceAll(result, "/", "_")
	result = strings.ReplaceAll(result, "=", "")
	return prefix + result
}

func isStringNilOrEmpty(str *string) bool {
	return str == nil || len(*str) == 0

}

func callAndMaybeRetry(fn func() error, delays []time.Duration) error {
	var err error
	for i, delay := range delays {
		err = fn()
		if err == nil {
			return nil
		}
		Error("Retrying operation", "attempt", i+1, "error", err)
		if i < len(delays)-1 { // Don't sleep after the last attempt
			time.Sleep(delay)
		}
	}
	return fmt.Errorf("failed after %d attempts: %w", len(delays), err)
}

// setToProperty sets the To property of the message m to the value of replyTo.
// If the message has no properties, it creates a new properties object.
// This function modifies the message in place.
func setToProperty(m *amqp.Message, replyTo *string) {
	if m.Properties == nil {
		m.Properties = &amqp.MessageProperties{}
	}
	m.Properties.To = replyTo
}
