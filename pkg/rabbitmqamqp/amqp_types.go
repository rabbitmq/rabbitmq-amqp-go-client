package rabbitmqamqp

import (
	"fmt"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/google/uuid"
)

// the following types are alias to the go-amqp package

type DeliveryState = amqp.DeliveryState
type StateAccepted = amqp.StateAccepted
type StateRejected = amqp.StateRejected
type StateReleased = amqp.StateReleased
type StateModified = amqp.StateModified

type iLinkerName interface {
	linkName() string
}

func getLinkName(l iLinkerName) string {
	if l == nil || l.linkName() == "" {
		return uuid.New().String()
	}
	return l.linkName()
}

// IConsumerOptions is the interface for configuring AMQP and stream consumers.

type IConsumerOptions interface {
	// linkName returns the name of the link
	// if not set it will return a random UUID
	linkName() string
	// initialCredits returns the initial credits for the link
	// if not set it will return 256
	initialCredits() int32

	// linkFilters returns the link filters for the link.
	// It is mostly used for the stream consumers.
	linkFilters() []amqp.LinkFilter

	// id returns the id of the consumer
	id() string

	// validate the consumer options based on the available features
	validate(available *featuresAvailable) error

	// isDirectReplyToEnable indicates if the direct reply to feature is enabled
	// mostly used for RPC consumers.
	// see https://www.rabbitmq.com/docs/direct-reply-to#overview
	isDirectReplyToEnable() bool

	// preSettled indicates if the consumer should use pre-settled delivery mode.
	// When enabled, messages arrive already settled from the broker, which makes
	// settlement from the client with a disposition frame not necessary.
	// This is the "fire-and-forget" or "at-most-once" mode.
	preSettled() bool

	priority() *Priority
}

func getInitialCredits(co IConsumerOptions) int32 {
	if co == nil || co.initialCredits() == 0 {
		return 256
	}
	return co.initialCredits()
}

func getLinkFilters(co IConsumerOptions) []amqp.LinkFilter {
	if co == nil {
		return nil
	}
	return co.linkFilters()
}

func getPreSettled(co IConsumerOptions) bool {
	if co == nil {
		return false
	}
	return co.preSettled()
}

type managementOptions struct {
}

func (mo *managementOptions) linkName() string {
	return linkPairName
}

func (mo *managementOptions) initialCredits() int32 {
	// by default i 256 but here we set it to 100. For the management is enough.
	return 100
}

func (mo *managementOptions) linkFilters() []amqp.LinkFilter {
	return nil
}

func (mo *managementOptions) id() string {
	return "management"
}

func (mo *managementOptions) validate(_ *featuresAvailable) error {
	return nil
}

func (mo *managementOptions) isDirectReplyToEnable() bool {
	return false
}

func (mo *managementOptions) preSettled() bool {
	return false
}

func (mo *managementOptions) priority() *Priority {
	return nil
}

// ConsumerSettleStrategy configures how the consumer receives and settles messages.
// Aligns with the settle strategy concept used across AMQP 1.0 clients.
type ConsumerSettleStrategy byte

const (
	// ExplicitSettle means that the consumer will be created with the default settings.
	// Message settle mode will be explicit via IDeliveryContext (accept, discard, requeue).
	ExplicitSettle ConsumerSettleStrategy = iota
	// DirectReplyTo means that the consumer will be created with the direct reply to feature enabled.
	// See https://www.rabbitmq.com/docs/direct-reply-to#overview. Message settle mode will be auto-settled
	// for direct reply to consumers.
	DirectReplyTo
	// PreSettled means that the consumer will be created with the pre-settled delivery mode.
	// The server settles the deliveries as soon as they are sent to the consumer,
	// so no acknowledgment is needed from the consumer side.
	PreSettled
)

type Priority struct {
	// The priority of the consumer. Higher values indicate higher priority.
	// Consumers with higher priority will receive messages before those with lower priority.
	// If multiple consumers have the same priority, messages are distributed in a round-robin fashion.
	Value int32
}

// ConsumerOptions represents the options for quorum and classic queues
type ConsumerOptions struct {
	// ReceiverLinkName is the name of the AMQP receiver link. See IConsumerOptions.linkName.
	ReceiverLinkName string
	// InitialCredits is the number of credits issued to the receiver link. See IConsumerOptions.initialCredits.
	// 0 means the default (256). A positive value enables automatic credit: credit is replenished
	// as deliveries are settled. -1 enables manual credit: the consumer receives nothing until the
	// application calls Consumer.IssueCredits; Consumer.Pause and Consumer.Unpause are available only in this mode.
	InitialCredits int32
	// The id of the consumer
	Id string

	// SettleStrategy configures how messages are received and settled.
	// See ConsumerSettleStrategy for more details.
	SettleStrategy ConsumerSettleStrategy

	// SingleActiveConsumerStateChanged, when non-nil, registers for FLOW link-state
	// updates for rabbitmq:active on this consumer link. Use with a quorum queue
	// declared using SingleActiveConsumer. See SingleActiveConsumerStateChangedFunc.
	SingleActiveConsumerStateChanged SingleActiveConsumerStateChangedFunc

	// ConsumerTimeout sets the rabbitmq:consumer-timeout AMQP 1.0 ATTACH link property
	// (expressed as milliseconds). Use with quorum or JMS queues to override the queue-level
	// x-consumer-timeout on a per-consumer basis. Requires RabbitMQ 4.3 or later.
	// Cannot be used with DirectReplyTo settle strategy.
	ConsumerTimeout time.Duration

	// OnDeliveryRelease is called when the broker releases a delivery due to consumer timeout.
	// See DeliveryReleaseFunc for details. Requires RabbitMQ 4.3 or later.
	OnDeliveryRelease DeliveryReleaseFunc

	// Priority sets the consumer priority (rabbitmq:priority AMQP 1.0 ATTACH link property). Higher values indicate higher priority.
	// Consumers with higher priority will receive messages before those with lower priority.
	// If multiple consumers have the same priority, messages are distributed in a round-robin fashion.
	// Requires RabbitMQ 4.3 or later.
	// if nil the consumer will have the default priority of 0.
	Priority *Priority
}

func (aco *ConsumerOptions) linkName() string {
	return aco.ReceiverLinkName
}

func (aco *ConsumerOptions) initialCredits() int32 {
	return aco.InitialCredits
}

func (aco *ConsumerOptions) linkFilters() []amqp.LinkFilter {
	return nil
}

func (aco *ConsumerOptions) id() string {
	return aco.Id
}

func (aco *ConsumerOptions) validate(available *featuresAvailable) error {
	// direct reply to is supported since RabbitMQ 4.2.0
	if aco.SettleStrategy == DirectReplyTo && !available.is42rMore {
		return fmt.Errorf("direct reply to feature is not supported. You need RabbitMQ 4.2 or later")
	}

	if aco.SingleActiveConsumerStateChanged != nil {
		if aco.SettleStrategy == DirectReplyTo {
			return fmt.Errorf("single active consumer state notification is not supported with DirectReplyTo settle strategy")
		}
		if !available.is43rMore {
			return fmt.Errorf("single active consumer state notification requires RabbitMQ 4.3 or later")
		}
	}

	if aco.ConsumerTimeout > 0 && aco.SettleStrategy == DirectReplyTo {
		return fmt.Errorf("consumer timeout is not supported with DirectReplyTo settle strategy")
	}

	if aco.OnDeliveryRelease != nil && !available.is43rMore {
		return fmt.Errorf("OnDeliveryRelease callback requires RabbitMQ 4.3 or later")
	}

	if aco.Priority != nil {
		if available != nil && !available.is43rMore {
			return fmt.Errorf("consumer priority is not supported. You need RabbitMQ 4.3 or later")
		}
	}

	return nil
}

func (aco *ConsumerOptions) isDirectReplyToEnable() bool {
	return aco.SettleStrategy == DirectReplyTo
}

func (aco *ConsumerOptions) preSettled() bool {
	return aco.SettleStrategy == PreSettled
}

func (aco *ConsumerOptions) priority() *Priority {
	return aco.Priority
}

type IOffsetSpecification interface {
	toLinkFilter() amqp.LinkFilter
}

// DescriptorCodeSqlFilter see:
// https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/amqp10_common/include/amqp10_filter.hrl
// see DESCRIPTOR_CODE_SQL_FILTER in rabbitmq-server
// DESCRIPTOR_CODE_SQL_FILTER is the uint64 code for amqpSqlFilter = "amqp:sql-filter"
const DescriptorCodeSqlFilter = 0x120

const sqlFilter = "sql-filter"
const rmqStreamFilter = "rabbitmq:stream-filter"
const rmqStreamOffsetSpec = "rabbitmq:stream-offset-spec"
const rmqStreamMatchUnfiltered = "rabbitmq:stream-match-unfiltered"
const amqpApplicationPropertiesFilter = "amqp:application-properties-filter"
const amqpPropertiesFilter = "amqp:properties-filter"

// rabbitmqActiveLinkStateProperty is the FLOW link-state key RabbitMQ 4.3+ uses
// for quorum queue single-active-consumer active (true) vs standby (false).
const rabbitmqActiveLinkStateProperty = "rabbitmq:active"

// SingleActiveConsumerStateChangedFunc is called when the broker reports quorum
// single-active-consumer state via AMQP 1.0 FLOW link-state (rabbitmq:active).
// Requires RabbitMQ 4.3+, a quorum queue declared with x-single-active-consumer,
// and cannot be used together with DirectReplyTo.
type SingleActiveConsumerStateChangedFunc func(consumer *Consumer, isActive bool)

// DeliveryReleaseFunc is called when the broker releases a delivery because the consumer
// did not settle it within the configured consumer timeout (x-consumer-timeout on the queue
// or rabbitmq:consumer-timeout on the AMQP attach frame).
//
// The provided deliveryCtx is a restricted IDeliveryContext: only Accept() is valid.
// Calling Discard, Requeue, or any other method returns ErrDeliveryReleaseInvalidOperation.
//
// Calling Accept() inside this callback sends an AMQP Accepted disposition back to the
// broker, which unlocks the consumer so it can receive further messages.
//
// Requires RabbitMQ 4.3 or later.
type DeliveryReleaseFunc func(deliveryCtx IDeliveryContext, message *amqp.Message)

const offsetFirst = "first"
const offsetNext = "next"
const offsetLast = "last"

type OffsetFirst struct {
}

func (of *OffsetFirst) toLinkFilter() amqp.LinkFilter {
	return amqp.NewLinkFilter(rmqStreamOffsetSpec, 0, offsetFirst)
}

type OffsetLast struct {
}

func (ol *OffsetLast) toLinkFilter() amqp.LinkFilter {
	return amqp.NewLinkFilter(rmqStreamOffsetSpec, 0, offsetLast)
}

type OffsetValue struct {
	Offset uint64
}

func (ov *OffsetValue) toLinkFilter() amqp.LinkFilter {
	return amqp.NewLinkFilter(rmqStreamOffsetSpec, 0, ov.Offset)
}

type OffsetNext struct {
}

func (on *OffsetNext) toLinkFilter() amqp.LinkFilter {
	return amqp.NewLinkFilter(rmqStreamOffsetSpec, 0, offsetNext)
}

type OffsetTimestamp struct {
	Timestamp time.Time
}

func (ot *OffsetTimestamp) toLinkFilter() amqp.LinkFilter {
	return amqp.NewLinkFilter(rmqStreamOffsetSpec, 0, ot.Timestamp)
}

// StreamFilterOptions represents the options that can be used to filter the stream data.
// It is used in the StreamConsumerOptions.
// See: https://www.rabbitmq.com/blog/2024/12/13/amqp-filter-expressions/
type StreamFilterOptions struct {
	// Filter values.
	Values []string
	//
	MatchUnfiltered bool

	// Filter the data based on Application Property
	ApplicationProperties map[string]any

	// Filter the data based on Message Properties
	Properties *amqp.MessageProperties

	/* SQLFilter: documentation https://www.rabbitmq.com/docs/next/stream-filtering#sql-filter-expressions
	It requires RabbitMQ 4.2 or later

	Example:
	<code>
	Define a message like:
	var  msg  := NewMessage([]byte(..))
	msg.Properties = &amqp.MessageProperties{Subject: ptr("mySubject"), To: ptr("To")}
	msg.ApplicationProperties = map[string]interface{}{"filter_key": "filter_value"}

	publisher.Publish(context.Background(), msg)
	Then you can create a consumer with a SQL filter like:
	consumer, err := connection.NewConsumer(context.Background(), "myQueue", &StreamConsumerOptions{
			InitialCredits: 200,
			Offset:         &OffsetFirst{},
			StreamFilterOptions: &StreamFilterOptions{
				SQL: "properties.subject LIKE '%mySubject%' AND properties.to = 'To' AND filter_key = 'filter_value'",
			},
		})
	</code>
	*/
	SQL string
}

/*
StreamConsumerOptions represents the options for stream queues
It is mandatory in case of creating a stream consumer.
*/
type StreamConsumerOptions struct {
	// ReceiverLinkName is the name of the AMQP receiver link. See IConsumerOptions.linkName.
	ReceiverLinkName string
	// InitialCredits is the number of credits issued to the receiver link. See IConsumerOptions.initialCredits.
	// 0 means the default (256). A positive value enables automatic credit: credit is replenished
	// as deliveries are settled. -1 enables manual credit: the consumer receives nothing until the
	// application calls Consumer.IssueCredits; Consumer.Pause and Consumer.Unpause are available only in this mode.
	InitialCredits int32
	// The offset specification for the stream consumer
	// see the interface implementations
	Offset              IOffsetSpecification
	StreamFilterOptions *StreamFilterOptions
	Id                  string
}

func (sco *StreamConsumerOptions) linkName() string {
	return sco.ReceiverLinkName
}

func (sco *StreamConsumerOptions) initialCredits() int32 {
	return sco.InitialCredits
}

func (sco *StreamConsumerOptions) linkFilters() []amqp.LinkFilter {
	var filters []amqp.LinkFilter

	filters = append(filters, sco.Offset.toLinkFilter())
	if sco.StreamFilterOptions != nil && !isStringNilOrEmpty(&sco.StreamFilterOptions.SQL) {
		// here we use DescriptorCodeSqlFilter as the code for the sql filter
		// since we need to create a simple DescribedType
		// see DescriptorCodeSqlFilter const for more information
		filters = append(filters, amqp.NewLinkFilter(sqlFilter, DescriptorCodeSqlFilter, sco.StreamFilterOptions.SQL))
	}

	if sco.StreamFilterOptions != nil && sco.StreamFilterOptions.Values != nil {
		var l []any
		for _, f := range sco.StreamFilterOptions.Values {
			l = append(l, f)
		}

		filters = append(filters, amqp.NewLinkFilter(rmqStreamFilter, 0, l))
		filters = append(filters, amqp.NewLinkFilter(rmqStreamMatchUnfiltered, 0, sco.StreamFilterOptions.MatchUnfiltered))
	}

	if sco.StreamFilterOptions != nil && sco.StreamFilterOptions.ApplicationProperties != nil {
		l := map[string]any{}
		for k, v := range sco.StreamFilterOptions.ApplicationProperties {
			l[k] = v
		}
		filters = append(filters, amqp.NewLinkFilter(amqpApplicationPropertiesFilter, 0, l))
	}

	if sco.StreamFilterOptions != nil && sco.StreamFilterOptions.Properties != nil {
		l := map[amqp.Symbol]any{}
		if sco.StreamFilterOptions.Properties.ContentType != nil {
			l["content-type"] = amqp.Symbol(*sco.StreamFilterOptions.Properties.ContentType)
		}

		if sco.StreamFilterOptions.Properties.ContentEncoding != nil {
			l["content-encoding"] = amqp.Symbol(*sco.StreamFilterOptions.Properties.ContentEncoding)
		}

		if sco.StreamFilterOptions.Properties.CorrelationID != nil {
			l["correlation-id"] = sco.StreamFilterOptions.Properties.CorrelationID
		}

		if sco.StreamFilterOptions.Properties.MessageID != nil {
			l["message-id"] = sco.StreamFilterOptions.Properties.MessageID
		}

		if sco.StreamFilterOptions.Properties.Subject != nil {
			l["subject"] = *sco.StreamFilterOptions.Properties.Subject
		}

		if sco.StreamFilterOptions.Properties.ReplyTo != nil {
			l["reply-to"] = *sco.StreamFilterOptions.Properties.ReplyTo
		}

		if sco.StreamFilterOptions.Properties.To != nil {
			l["to"] = *sco.StreamFilterOptions.Properties.To
		}

		if sco.StreamFilterOptions.Properties.GroupID != nil {
			l["group-id"] = *sco.StreamFilterOptions.Properties.GroupID
		}

		if sco.StreamFilterOptions.Properties.UserID != nil {
			l["user-id"] = sco.StreamFilterOptions.Properties.UserID
		}

		if sco.StreamFilterOptions.Properties.AbsoluteExpiryTime != nil {
			l["absolute-expiry-time"] = sco.StreamFilterOptions.Properties.AbsoluteExpiryTime
		}

		if sco.StreamFilterOptions.Properties.CreationTime != nil {
			l["creation-time"] = sco.StreamFilterOptions.Properties.CreationTime
		}

		if sco.StreamFilterOptions.Properties.GroupSequence != nil {
			l["group-sequence"] = *sco.StreamFilterOptions.Properties.GroupSequence
		}

		if sco.StreamFilterOptions.Properties.ReplyToGroupID != nil {
			l["reply-to-group-id"] = *sco.StreamFilterOptions.Properties.ReplyToGroupID
		}

		if len(l) > 0 {
			filters = append(filters, amqp.NewLinkFilter(amqpPropertiesFilter, 0, l))
		}
	}

	return filters
}

func (sco *StreamConsumerOptions) id() string {
	return sco.Id
}

func (sco *StreamConsumerOptions) validate(available *featuresAvailable) error {
	if sco.StreamFilterOptions == nil {
		return nil
	}

	if sco.StreamFilterOptions.Properties != nil {
		if !available.is41OrMore {
			return fmt.Errorf("stream consumer with properties filter is not supported. You need RabbitMQ 4.1 or later")
		}
	}

	if !isStringNilOrEmpty(&sco.StreamFilterOptions.SQL) {
		if !available.is42rMore {
			return fmt.Errorf("stream consumer with SQL filter is not supported. You need RabbitMQ 4.2 or later")
		}
		return nil
	}
	return nil
}

func (sco *StreamConsumerOptions) isDirectReplyToEnable() bool {
	return false
}

// for stream queues preSettled is always false.
// preSettled does not make sense for stream consumers.
func (sco *StreamConsumerOptions) preSettled() bool {
	return false
}

func (sco *StreamConsumerOptions) priority() *Priority {
	return nil
}

///// PublisherOptions /////

type IPublisherOptions interface {
	linkName() string
	id() string
	maxInFlight() int
	publishTimeout() time.Duration
}

// DefaultMaxInFlight is the default maximum number of pending PublishAsync goroutines.
const DefaultMaxInFlight = 256

// DefaultPublishTimeout is the default timeout for waiting on broker confirmation in PublishAsync.
const DefaultPublishTimeout = 10 * time.Second

// PublishAsyncCallback is the callback invoked when an async publish completes or
// when waiting for broker confirmation fails.
// On success, result is non-nil and err is nil.
// On failure (for example, timeout or confirmation-wait error), result is nil and
// err describes the failure.
type PublishAsyncCallback func(result *PublishResult, err error)

type PublisherOptions struct {
	Id             string
	SenderLinkName string

	// MaxInFlight limits the number of concurrent pending PublishAsync operations.
	// When the limit is reached, PublishAsync blocks until a slot becomes available.
	// Defaults to DefaultMaxInFlight (256) if zero.
	// MaxInFlight could be the number of go-routines executed.
	MaxInFlight int

	// PublishTimeout is the maximum time to wait for broker confirmation
	// in PublishAsync before the callback receives a timeout error.
	// Defaults to DefaultPublishTimeout (10s) if zero.
	PublishTimeout time.Duration
}

func (apo *PublisherOptions) linkName() string {
	return apo.SenderLinkName
}

func (apo *PublisherOptions) id() string {
	return apo.Id
}

func (apo *PublisherOptions) maxInFlight() int {
	if apo == nil || apo.MaxInFlight <= 0 {
		return DefaultMaxInFlight
	}
	return apo.MaxInFlight
}

func (apo *PublisherOptions) publishTimeout() time.Duration {
	if apo == nil || apo.PublishTimeout <= 0 {
		return DefaultPublishTimeout
	}
	return apo.PublishTimeout
}
