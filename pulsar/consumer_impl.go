// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package pulsar

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/crypto"
	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	pkgerrors "github.com/pkg/errors"
)

const defaultNackRedeliveryDelay = 1 * time.Minute

type acker interface {
	// AckID does not handle errors returned by the Broker side, so no need to wait for doneCh to finish.
	AckID(id MessageID) error
	AckIDList(msgIDs []MessageID) error
	AckIDWithResponse(id MessageID) error
	AckIDWithTxn(msgID MessageID, txn Transaction) error
	AckIDCumulative(msgID MessageID) error
	AckIDWithResponseCumulative(msgID MessageID) error
	NackID(id MessageID)
	NackMsg(msg Message)
}

type consumer struct {
	topic   string
	client  *client
	options ConsumerOptions

	consumers                 atomic.Value
	consumerName              string
	disableForceTopicCreation bool

	paused atomic.Bool

	// channel used to deliver message to clients
	messageCh chan ConsumerMessage

	dlq           *dlqRouter
	rlq           *retryRouter
	closeOnce     sync.Once
	closeCh       chan struct{}
	errorCh       chan error
	stopDiscovery func()

	// alignMu serializes partition-alignment runs so the background discovery
	// loop cannot overlap with itself or with Close. closed is set under the
	// same lock by Close, guaranteeing no partition consumer is created (and
	// leaked) after shutdown has started.
	alignMu sync.Mutex
	closed  bool

	log     log.Logger
	metrics *internal.LeveledMetrics
}

func newConsumer(client *client, options ConsumerOptions) (Consumer, error) {

	if options.RetryEnable && options.EnableZeroQueueConsumer {
		return nil, newError(InvalidConfiguration, "ZeroQueueConsumer is not supported with RetryEnable")
	}

	if options.Topic == "" && options.Topics == nil && options.TopicsPattern == "" {
		return nil, newError(TopicNotFound, "topic is required")
	}

	if options.SubscriptionName == "" {
		return nil, newError(SubscriptionNotFound, "subscription name is required for consumer")
	}

	if options.PriorityLevel < 0 || options.PriorityLevel > math.MaxInt32 {
		return nil, newError(InvalidConfiguration, "priority level must be >= 0 and <= math.MaxInt32")
	}

	if options.ReceiverQueueSize <= 0 {
		options.ReceiverQueueSize = defaultReceiverQueueSize
	}

	if options.EnableZeroQueueConsumer {
		options.ReceiverQueueSize = 0
	}

	if options.Interceptors == nil {
		options.Interceptors = defaultConsumerInterceptors
	}

	if options.Name == "" {
		options.Name = generateRandomName()
	}

	if options.Schema != nil && options.Schema.GetSchemaInfo() != nil {
		if options.Schema.GetSchemaInfo().Type == NONE {
			options.Schema = NewBytesSchema(nil)
		}
	}

	if options.MaxPendingChunkedMessage == 0 {
		options.MaxPendingChunkedMessage = 100
	}

	if options.ExpireTimeOfIncompleteChunk == 0 {
		options.ExpireTimeOfIncompleteChunk = time.Minute
	}

	if options.NackBackoffPolicy == nil && options.EnableDefaultNackBackoffPolicy {
		options.NackBackoffPolicy = new(defaultNackBackoffPolicy)
	}

	if options.NackPrecisionBit == nil {
		options.NackPrecisionBit = ptr(defaultNackPrecisionBit)
	} else if *options.NackPrecisionBit < 0 {
		return nil, newError(InvalidConfiguration, "NackPrecisionBit cannot be negative")
	}

	// The fixed delay is only used when no NackBackoffPolicy is set.
	if options.NackBackoffPolicy == nil && options.NackRedeliveryDelay < 0 {
		return nil, newError(InvalidConfiguration, "NackRedeliveryDelay cannot be negative")
	}

	// did the user pass in a message channel?
	messageCh := options.MessageChannel
	if options.MessageChannel == nil {
		messageCh = make(chan ConsumerMessage, 10)
	}

	if options.RetryEnable {
		usingTopic := ""
		if options.Topic != "" {
			usingTopic = options.Topic
		} else if len(options.Topics) > 0 {
			usingTopic = options.Topics[0]
		}
		tn, err := internal.ParseTopicName(usingTopic)
		if err != nil {
			return nil, err
		}

		topicName := internal.TopicNameWithoutPartitionPart(tn)

		retryTopic := topicName + "-" + options.SubscriptionName + RetryTopicSuffix
		dlqTopic := topicName + "-" + options.SubscriptionName + DlqTopicSuffix

		oldRetryTopic := tn.Domain + "://" + tn.Namespace + "/" + options.SubscriptionName + RetryTopicSuffix
		oldDlqTopic := tn.Domain + "://" + tn.Namespace + "/" + options.SubscriptionName + DlqTopicSuffix

		// Check for old topic naming format.
		// When DLQ policy is not provided, check both old topics for backward compatibility.
		checkTopicIsExists := func(topic string) bool {
			r, err := client.lookupService.GetPartitionedTopicMetadata(topic)
			return err == nil && r != nil && r.Partitions > 0
		}
		resolveTopic := func(current, old, defaultTopic string) string {
			if current != "" {
				return current
			}
			if checkTopicIsExists(old) {
				return old
			}
			return defaultTopic
		}
		if options.DLQ == nil {
			options.DLQ = &DLQPolicy{
				MaxDeliveries: MaxReconsumeTimes,
			}
		}
		options.DLQ.DeadLetterTopic = resolveTopic(
			options.DLQ.DeadLetterTopic,
			oldDlqTopic,
			dlqTopic,
		)
		options.DLQ.RetryLetterTopic = resolveTopic(
			options.DLQ.RetryLetterTopic,
			oldRetryTopic,
			retryTopic,
		)

		if options.Topic != "" && len(options.Topics) == 0 {
			options.Topics = []string{options.Topic, options.DLQ.RetryLetterTopic}
			options.Topic = ""
		} else if options.Topic == "" && len(options.Topics) > 0 {
			options.Topics = append(options.Topics, options.DLQ.RetryLetterTopic)
		}
	}

	var sourceTopic string
	if options.RetryEnable && len(options.Topics) == 2 && options.Topics[1] == options.DLQ.RetryLetterTopic {
		//	when RetryEnable=true, options.Topic and RetryLetterTopic will be appended to the options.Topics
		//	we need to try to find previous options.Topic from options.Topics
		sourceTopic = options.Topics[0]
	} else {
		sourceTopic = options.Topic
	}
	dlq, err := newDlqRouter(client, options.DLQ, sourceTopic, options.SubscriptionName, options.Name,
		options.BackOffPolicyFunc, client.log)
	if err != nil {
		return nil, err
	}
	rlq, err := newRetryRouter(client, options.DLQ, options.RetryEnable, options.BackOffPolicyFunc, client.log)
	if err != nil {
		return nil, err
	}

	// normalize as FQDN topics
	var tns []*internal.TopicName
	// single topic consumer
	if options.Topic != "" || len(options.Topics) == 1 {
		topic := options.Topic
		if topic == "" {
			topic = options.Topics[0]
		}

		if tns, err = validateTopicNames(topic); err != nil {
			return nil, err
		}
		topic = tns[0].Name
		err = addMessageCryptoIfMissing(client, &options, topic)
		if err != nil {
			return nil, err
		}
		return newInternalConsumer(client, options, topic, messageCh, dlq, rlq, false)
	}

	if len(options.Topics) > 1 {
		if tns, err = validateTopicNames(options.Topics...); err != nil {
			return nil, err
		}
		for i := range options.Topics {
			options.Topics[i] = tns[i].Name
		}
		options.Topics = distinct(options.Topics)

		err = addMessageCryptoIfMissing(client, &options, options.Topics)
		if err != nil {
			return nil, err
		}

		return newMultiTopicConsumer(client, options, options.Topics, messageCh, dlq, rlq)
	}

	if options.TopicsPattern != "" {
		tn, err := internal.ParseTopicName(options.TopicsPattern)
		if err != nil {
			return nil, err
		}

		pattern, err := extractTopicPattern(tn)
		if err != nil {
			return nil, err
		}

		err = addMessageCryptoIfMissing(client, &options, tn.Name)
		if err != nil {
			return nil, err
		}

		return newRegexConsumer(client, options, tn, pattern, messageCh, dlq, rlq)
	}

	return nil, newError(InvalidTopicName, "topic name is required for consumer")
}

func newInternalConsumer(client *client, options ConsumerOptions, topic string,
	messageCh chan ConsumerMessage, dlq *dlqRouter, rlq *retryRouter, disableForceTopicCreation bool) (Consumer, error) {
	partitions, err := client.TopicPartitions(topic)
	if err != nil {
		return nil, err
	}

	if len(partitions) > 1 && options.EnableZeroQueueConsumer {
		return nil, pkgerrors.New("ZeroQueueConsumer is not supported for partitioned topics")
	}

	if len(partitions) == 1 && options.EnableZeroQueueConsumer {
		return newZeroConsumer(client, options, partitions[0], messageCh, dlq, rlq, disableForceTopicCreation)
	}

	consumer := &consumer{
		topic:                     topic,
		client:                    client,
		options:                   options,
		disableForceTopicCreation: disableForceTopicCreation,
		messageCh:                 messageCh,
		closeCh:                   make(chan struct{}),
		errorCh:                   make(chan error),
		dlq:                       dlq,
		rlq:                       rlq,
		log:                       client.log.SubLogger(log.Fields{"topic": topic}),
		consumerName:              options.Name,
		metrics:                   client.metrics.GetLeveledMetrics(topic),
	}

	err = consumer.internalTopicSubscribeToPartitions()
	if err != nil {
		return nil, err
	}

	// set up timer to monitor for new partitions being added
	duration := options.AutoDiscoveryPeriod
	if duration <= 0 {
		duration = defaultAutoDiscoveryDuration
	}
	consumer.stopDiscovery = consumer.runBackgroundPartitionDiscovery(duration)

	consumer.metrics.ConsumersOpened.Inc()
	return consumer, nil
}

// Name returns the name of consumer.
func (c *consumer) Name() string {
	return c.consumerName
}

func (c *consumer) Pause() {
	c.paused.Store(true)
	for _, pc := range c.partitionConsumers() {
		pc.pause()
	}
}

func (c *consumer) Resume() {
	c.paused.Store(false)
	for _, pc := range c.partitionConsumers() {
		pc.resume()
	}
}

func (c *consumer) Paused() bool {
	return c.paused.Load()
}

func (c *consumer) runBackgroundPartitionDiscovery(period time.Duration) (cancel func()) {
	var wg sync.WaitGroup
	stopDiscoveryCh := make(chan struct{})
	ticker := time.NewTicker(period)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopDiscoveryCh:
				return
			case <-ticker.C:
				c.log.Debug("Auto discovering new partitions")
				c.internalTopicSubscribeToPartitions()
			}
		}
	}()

	return func() {
		ticker.Stop()
		close(stopDiscoveryCh)
		wg.Wait()
	}
}

// internalTopicSubscribeToPartitions aligns the active partition consumers with the
// topic's current partition set. It runs on every background discovery tick.
//
// The alignment is a set-diff against the published consumer snapshot rather than a
// length comparison, which makes all four topology changes converge without a restart:
//
//   - expansion: consumers for the added partition indexes are created and start
//     dispatching within this discovery cycle.
//   - contraction: consumers for indexes that disappeared are removed from the
//     snapshot and then closed so no goroutine, connection or handler is leaked.
//   - delete-and-recreate with the same partition count: indexes whose partition
//     topic identity changed are rebuilt, instead of being silently skipped.
//   - creation failure: every consumer created during this run is released, the
//     previously published snapshot is left untouched, and the next tick retries.
//
// Reads (Receive/Ack/Pause/Resume) keep working throughout because the in-use slice is
// replaced atomically via copy-on-write and the returned snapshot is treated as
// immutable.
func (c *consumer) internalTopicSubscribeToPartitions() error {
	partitions, err := c.client.TopicPartitions(c.topic)
	if err != nil {
		return err
	}

	// Serialize against concurrent discovery ticks and against Close so that two
	// alignments can never interleave and a closing consumer never races a publish.
	c.alignMu.Lock()
	defer c.alignMu.Unlock()

	if c.closed {
		return newError(ConsumerClosed, "consumer is closed")
	}

	oldConsumers := c.partitionConsumers()
	newNumPartitions := len(partitions)

	// Build the desired snapshot. A partition consumer is reused only when it already
	// serves the exact same partition topic at that index; anything else is replaced.
	desired := make([]*partitionConsumer, newNumPartitions)
	toCreate := make([]int, 0)
	for idx, partitionTopic := range partitions {
		if idx < len(oldConsumers) && oldConsumers[idx] != nil && oldConsumers[idx].topic == partitionTopic {
			desired[idx] = oldConsumers[idx]
		} else {
			toCreate = append(toCreate, idx)
		}
	}

	// Nothing to create and the desired set has the same size as the one currently
	// published: every index was reused, so the partition set is unchanged. A non-empty
	// old set shrinking to zero still reaches the create/publish/close path below.
	if len(toCreate) == 0 && newNumPartitions == len(oldConsumers) {
		c.log.Debug("Partition set has not changed")
		return nil
	}

	// Create every missing partition consumer concurrently through the real
	// newPartitionConsumer path (broker lookup + subscribe + dispatcher resources).
	type createResult struct {
		partition int
		consumer  *partitionConsumer
		err       error
	}
	resultCh := make(chan createResult, len(toCreate))
	var wg sync.WaitGroup
	wg.Add(len(toCreate))
	for _, partitionIdx := range toCreate {
		partitionTopic := partitions[partitionIdx]
		go func(partitionIdx int, partitionTopic string) {
			defer wg.Done()
			opts := newPartitionConsumerOpts(partitionTopic, c.consumerName, partitionIdx, c.options)
			pc, createErr := newPartitionConsumer(c, c.client, opts, c.messageCh, c.dlq, c.metrics, false)
			resultCh <- createResult{partition: partitionIdx, consumer: pc, err: createErr}
		}(partitionIdx, partitionTopic)
	}
	wg.Wait()
	close(resultCh)

	var createErr error
	for res := range resultCh {
		if res.err != nil {
			createErr = res.err
			continue
		}
		desired[res.partition] = res.consumer
	}

	if createErr != nil {
		// Roll back only the consumers created in this run. Reused consumers stay in the
		// published snapshot and must not be touched, so a failed discovery leaves the
		// consumer fully functional and the next tick can retry from a clean state.
		for _, idx := range toCreate {
			if pc := desired[idx]; pc != nil {
				pc.Close()
			}
		}
		c.log.WithError(createErr).Warn("Failed to align partition consumers; will retry on the next discovery cycle")
		return createErr
	}

	// New partitions must inherit the parent's pause state before they can deliver.
	// Pause them privately before the snapshot is published so that no dispatcher can
	// issue permits or emit messages between publication and the Pause() call.
	paused := c.paused.Load()
	for _, idx := range toCreate {
		if paused {
			desired[idx].pause()
		}
	}

	// Publish the complete new snapshot before starting any new dispatcher. Readers that
	// loaded the old snapshot keep using it; new readers observe all partitions at once.
	c.consumers.Store(append([]*partitionConsumer(nil), desired...))

	for _, idx := range toCreate {
		desired[idx].startDispatcher()
	}

	// Release consumers that no longer map to a partition in the new snapshot. This runs
	// after publication so in-flight Receive/Ack calls that hold the old snapshot still
	// reach a live consumer; the swap is what removes them from routing, guaranteeing a
	// partition is never served by two consumers at once.
	kept := make(map[*partitionConsumer]struct{}, newNumPartitions)
	for _, pc := range desired {
		kept[pc] = struct{}{}
	}
	removed := 0
	var closeWg sync.WaitGroup
	for _, pc := range oldConsumers {
		if pc == nil {
			continue
		}
		if _, ok := kept[pc]; ok {
			continue
		}
		removed++
		closeWg.Add(1)
		go func(pc *partitionConsumer) {
			defer closeWg.Done()
			pc.Close()
		}(pc)
	}
	closeWg.Wait()

	c.metrics.ConsumersPartitions.Set(float64(newNumPartitions))
	c.log.WithField("partitions", newNumPartitions).
		WithField("created", len(toCreate)).
		WithField("removed", removed).
		Info("Aligned partition consumers with the topic partition set")
	return nil
}

func newPartitionConsumerOpts(topic, consumerName string, idx int, options ConsumerOptions) *partitionConsumerOpts {

	var nackRedeliveryDelay time.Duration
	if options.NackRedeliveryDelay == 0 {
		nackRedeliveryDelay = defaultNackRedeliveryDelay
	} else {
		nackRedeliveryDelay = options.NackRedeliveryDelay
	}
	return &partitionConsumerOpts{
		topic:                       topic,
		consumerName:                consumerName,
		subscription:                options.SubscriptionName,
		subscriptionType:            options.Type,
		subscriptionInitPos:         options.SubscriptionInitialPosition,
		partitionIdx:                idx,
		priorityLevel:               options.PriorityLevel,
		receiverQueueSize:           options.ReceiverQueueSize,
		nackRedeliveryDelay:         nackRedeliveryDelay,
		nackBackoffPolicy:           options.NackBackoffPolicy,
		nackPrecisionBit:            options.NackPrecisionBit,
		metadata:                    options.Properties,
		subProperties:               options.SubscriptionProperties,
		replicateSubscriptionState:  options.ReplicateSubscriptionState,
		startMessageID:              options.startMessageID,
		startMessageIDInclusive:     options.StartMessageIDInclusive,
		subscriptionMode:            options.SubscriptionMode,
		readCompacted:               options.ReadCompacted,
		interceptors:                options.Interceptors,
		maxReconnectToBroker:        options.MaxReconnectToBroker,
		backOffPolicyFunc:           options.BackOffPolicyFunc,
		keySharedPolicy:             options.KeySharedPolicy,
		schema:                      options.Schema,
		decryption:                  options.Decryption,
		ackWithResponse:             options.AckWithResponse,
		maxPendingChunkedMessage:    options.MaxPendingChunkedMessage,
		expireTimeOfIncompleteChunk: options.ExpireTimeOfIncompleteChunk,
		autoAckIncompleteChunk:      options.AutoAckIncompleteChunk,
		consumerEventListener:       options.EventListener,
		enableBatchIndexAck:         options.EnableBatchIndexAcknowledgment,
		ackGroupingOptions:          options.AckGroupingOptions,
		autoReceiverQueueSize:       options.EnableAutoScaledReceiverQueueSize,
		enableZeroQueueConsumer:     options.EnableZeroQueueConsumer,
	}
}

func (c *consumer) Subscription() string {
	return c.options.SubscriptionName
}

func (c *consumer) Unsubscribe() error {
	return c.unsubscribe(false)
}

func (c *consumer) UnsubscribeForce() error {
	return c.unsubscribe(true)
}

func (c *consumer) unsubscribe(force bool) error {
	consumers := c.partitionConsumers()
	var errMsg string
	for _, consumer := range consumers {
		if err := consumer.unsubscribe(force); err != nil {
			errMsg += fmt.Sprintf("topic %s, subscription %s: %s", consumer.topic, c.Subscription(), err)
		}
	}
	if errMsg != "" {
		return errors.New(errMsg)
	}
	return nil
}

func (c *consumer) GetLastMessageIDs() ([]TopicMessageID, error) {
	consumers := c.partitionConsumers()
	ids := make([]TopicMessageID, 0)
	for _, pc := range consumers {
		id, err := pc.getLastMessageID()
		tm := &topicMessageID{topic: pc.topic, track: id}
		if err != nil {
			return nil, err
		}
		ids = append(ids, tm)
	}
	return ids, nil
}

func (c *consumer) Receive(ctx context.Context) (message Message, err error) {
	for {
		select {
		case <-c.closeCh:
			return nil, newError(ConsumerClosed, "consumer closed")
		case cm, ok := <-c.messageCh:
			if !ok {
				return nil, newError(ConsumerClosed, "consumer closed")
			}
			return cm.Message, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (c *consumer) AckWithTxn(msg Message, txn Transaction) error {
	msgID := msg.ID()
	consumer, err := findPartitionConsumer(c.partitionConsumers(), msgID)
	if err != nil {
		return err
	}
	return consumer.AckIDWithTxn(msgID, txn)
}

// Chan return the message chan to users
func (c *consumer) Chan() <-chan ConsumerMessage {
	return c.messageCh
}

// Ack the consumption of a single message
func (c *consumer) Ack(msg Message) error {
	return c.AckID(msg.ID())
}

// AckID the consumption of a single message, identified by its MessageID
func (c *consumer) AckID(msgID MessageID) error {
	consumer, err := findPartitionConsumer(c.partitionConsumers(), msgID)
	if err != nil {
		return err
	}
	if c.options.AckWithResponse {
		return consumer.AckIDWithResponse(msgID)
	}
	return consumer.AckID(msgID)
}

func (c *consumer) AckIDList(msgIDs []MessageID) error {
	return ackIDListFromMultiTopics(c.log, msgIDs, func(msgID MessageID) (acker, error) {
		return findPartitionConsumer(c.partitionConsumers(), msgID)
	})
}

// AckCumulative the reception of all the messages in the stream up to (and including)
// the provided message, identified by its MessageID
func (c *consumer) AckCumulative(msg Message) error {
	return c.AckIDCumulative(msg.ID())
}

// AckIDCumulative the reception of all the messages in the stream up to (and including)
// the provided message, identified by its MessageID
func (c *consumer) AckIDCumulative(msgID MessageID) error {
	consumer, err := findPartitionConsumer(c.partitionConsumers(), msgID)
	if err != nil {
		return err
	}
	if c.options.AckWithResponse {
		return consumer.AckIDWithResponseCumulative(msgID)
	}
	return consumer.AckIDCumulative(msgID)
}

// ReconsumeLater mark a message for redelivery after custom delay
func (c *consumer) ReconsumeLater(msg Message, delay time.Duration) {
	c.ReconsumeLaterWithCustomProperties(msg, map[string]string{}, delay)
}

// ReconsumeLaterWithCustomProperties mark a message for redelivery after custom delay with custom properties
func (c *consumer) ReconsumeLaterWithCustomProperties(msg Message, customProperties map[string]string,
	delay time.Duration) {
	if delay < 0 {
		delay = 0
	}

	if !checkMessageIDType(msg.ID()) {
		c.log.Warnf("invalid message id type %T", msg.ID())
		return
	}

	msgID := c.messageID(msg.ID())
	if msgID == nil {
		return
	}

	props := make(map[string]string)
	for k, v := range msg.Properties() {
		props[k] = v
	}

	for k, v := range customProperties {
		props[k] = v
	}

	reconsumeTimes := 1
	if s, ok := props[SysPropertyReconsumeTimes]; ok {
		reconsumeTimes, _ = strconv.Atoi(s)
		reconsumeTimes++
	} else {
		props[SysPropertyRealTopic] = msg.Topic()
		// the legacy key is still written for older readers; see SysPropertyOriginMessageID
		props[SysPropertyOriginMessageID] = msgID.messageID.String()
		props[PropertyOriginMessageID] = msgID.messageID.String()
	}
	props[SysPropertyReconsumeTimes] = strconv.Itoa(reconsumeTimes)
	props[SysPropertyDelayTime] = fmt.Sprintf("%d", int64(delay)/1e6)

	consumerMsg := ConsumerMessage{
		Consumer: c,
		// Copy msgID so that dlq/rlq router can ack this msg after successfully sent to new topic
		Message: &message{
			payLoad:     msg.Payload(),
			key:         msg.Key(),
			orderingKey: msg.OrderingKey(),
			properties:  props,
			eventTime:   msg.EventTime(),
			msgID:       msgID,
		},
	}
	if uint32(reconsumeTimes) > c.dlq.policy.MaxDeliveries {
		c.dlq.Chan() <- consumerMsg
	} else {
		c.rlq.Chan() <- RetryMessage{
			consumerMsg: consumerMsg,
			producerMsg: ProducerMessage{
				Payload:      msg.Payload(),
				Key:          msg.Key(),
				OrderingKey:  msg.OrderingKey(),
				Properties:   props,
				DeliverAfter: delay,
				EventTime:    msg.EventTime(),
			},
		}
	}
}

func (c *consumer) Nack(msg Message) {
	if !checkMessageIDType(msg.ID()) {
		c.log.Warnf("invalid message id type %T", msg.ID())
		return
	}
	if c.options.EnableDefaultNackBackoffPolicy || c.options.NackBackoffPolicy != nil {
		mid := c.messageID(msg.ID())
		if mid == nil {
			return
		}

		if mid.consumer != nil {
			mid.NackByMsg(msg)
			return
		}
		if consumer, err := findPartitionConsumer(c.partitionConsumers(), mid); err == nil {
			consumer.NackMsg(msg)
		}
		return
	}

	c.NackID(msg.ID())
}

func (c *consumer) NackID(msgID MessageID) {
	if consumer, err := findPartitionConsumer(c.partitionConsumers(), msgID); err == nil {
		consumer.NackID(msgID)
	}
}

func (c *consumer) Close() {
	c.closeWithCause(nil)
}

// closeWithCause closes the consumer and notifies any ConsumerCloseInterceptor
// with the supplied cause. The hook fires exactly once per consumer; the cause
// is captured by the goroutine that wins closeOnce so concurrent callers cannot
// race the value.
func (c *consumer) closeWithCause(err error) {
	c.closeOnce.Do(func() {
		// Stop the background discovery loop first, then take the alignment lock. Any
		// in-flight alignment finishes before we proceed, and no new partition consumer
		// can be created once closed is set, so every consumer we are about to close is
		// the complete set and nothing is leaked behind us.
		c.stopDiscovery()

		c.alignMu.Lock()
		c.closed = true
		consumers := c.partitionConsumers()
		c.alignMu.Unlock()

		var wg sync.WaitGroup
		for i := range consumers {
			wg.Add(1)
			go func(pc *partitionConsumer) {
				defer wg.Done()
				pc.Close()
			}(consumers[i])
		}
		wg.Wait()
		close(c.closeCh)
		c.client.handlers.Del(c)
		c.dlq.close()
		c.rlq.close()
		c.metrics.ConsumersClosed.Inc()
		c.metrics.ConsumersPartitions.Sub(float64(len(consumers)))
		c.options.Interceptors.OnConsumerClose(c, err)
	})
}

func (c *consumer) Seek(msgID MessageID) error {
	consumers := c.partitionConsumers()

	if len(consumers) > 1 {
		return newError(SeekFailed, "for partition topic, seek command should perform on the individual partitions")
	}

	var consumer *partitionConsumer
	if len(consumers) == 1 && msgID.PartitionIdx() == -1 {
		// EarliestMessageID() and LatestMessageID() use -1 as the partition index.
		// There is only one partition consumer here, so that is the one to seek.
		consumer = consumers[0]
	} else {
		var err error
		if consumer, err = findPartitionConsumer(consumers, msgID); err != nil {
			return err
		}
	}
	consumer.pauseDispatchMessage()
	// clear messageCh
	for len(c.messageCh) > 0 {
		<-c.messageCh
	}

	return consumer.Seek(msgID)
}

func (c *consumer) SeekByTime(time time.Time) error {
	var errs error
	consumers := c.partitionConsumers()

	for _, cons := range consumers {
		cons.pauseDispatchMessage()
	}
	// clear messageCh
	for len(c.messageCh) > 0 {
		<-c.messageCh
	}

	// run SeekByTime on every partition of topic
	for _, cons := range consumers {
		if err := cons.SeekByTime(time); err != nil {
			msg := fmt.Sprintf("unable to SeekByTime for topic=%s subscription=%s", c.topic, c.Subscription())
			errs = pkgerrors.Wrap(newError(SeekFailed, err.Error()), msg)
		}
	}

	return errs
}

func findPartitionConsumer(consumers []*partitionConsumer, msgID MessageID) (*partitionConsumer, error) {
	partition := int(msgID.PartitionIdx())
	if len(consumers) == 1 && consumers[0].isNonPartitionedTopicMessageID(msgID) {
		return consumers[0], nil
	}
	if partition < 0 || partition >= len(consumers) {
		return nil, fmt.Errorf("invalid partition index %d expected a partition between [0-%d]",
			partition, len(consumers)-1)
	}
	return consumers[partition], nil
}

func (c *consumer) partitionConsumers() []*partitionConsumer {
	v := c.consumers.Load()
	if v == nil {
		return nil
	}
	// The slice stored in c.consumers is published via copy-on-write.
	// Callers must treat the returned slice as immutable.
	return v.([]*partitionConsumer)
}

func (c *consumer) hasNext() bool {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // Make sure all paths cancel the context to avoid context leak

	consumers := c.partitionConsumers()

	var wg sync.WaitGroup
	wg.Add(len(consumers))

	hasNext := make(chan bool)
	for _, pc := range consumers {
		go func() {
			defer wg.Done()
			if pc.hasNext() {
				select {
				case hasNext <- true:
				case <-ctx.Done():
				}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(hasNext) // Close the channel after all goroutines have finished
	}()

	// Wait for either a 'true' result or for all goroutines to finish
	for hn := range hasNext {
		if hn {
			return true
		}
	}

	return false
}

func (c *consumer) setLastDequeuedMsg(msgID MessageID) error {
	consumer, err := findPartitionConsumer(c.partitionConsumers(), msgID)
	if err != nil {
		return err
	}
	consumer.lastDequeuedMsg = toTrackingMessageID(msgID)
	return nil
}

var r = &random{
	R: rand.New(rand.NewSource(time.Now().UnixNano())),
}

type random struct {
	sync.Mutex
	R *rand.Rand
}

func generateRandomName() string {
	r.Lock()
	defer r.Unlock()
	chars := "abcdefghijklmnopqrstuvwxyz"
	bytes := make([]byte, 5)
	for i := range bytes {
		bytes[i] = chars[r.R.Intn(len(chars))]
	}
	return string(bytes)
}

func distinct(fqdnTopics []string) []string {
	set := make(map[string]struct{})
	uniques := make([]string, 0, len(fqdnTopics))
	for _, topic := range fqdnTopics {
		if _, ok := set[topic]; !ok {
			set[topic] = struct{}{}
			uniques = append(uniques, topic)
		}
	}
	return uniques
}

func toProtoSubType(st SubscriptionType) pb.CommandSubscribe_SubType {
	switch st {
	case Exclusive:
		return pb.CommandSubscribe_Exclusive
	case Shared:
		return pb.CommandSubscribe_Shared
	case Failover:
		return pb.CommandSubscribe_Failover
	case KeyShared:
		return pb.CommandSubscribe_Key_Shared
	}

	return pb.CommandSubscribe_Exclusive
}

func toProtoInitialPosition(p SubscriptionInitialPosition) pb.CommandSubscribe_InitialPosition {
	switch p {
	case SubscriptionPositionLatest:
		return pb.CommandSubscribe_Latest
	case SubscriptionPositionEarliest:
		return pb.CommandSubscribe_Earliest
	}

	return pb.CommandSubscribe_Latest
}

func (c *consumer) messageID(msgID MessageID) *trackingMessageID {
	if _, err := findPartitionConsumer(c.partitionConsumers(), msgID); err != nil {
		return nil
	}
	return toTrackingMessageID(msgID)
}

func addMessageCryptoIfMissing(client *client, options *ConsumerOptions, topics interface{}) error {
	// decryption is enabled, use default messagecrypto if not provided
	if options.Decryption != nil && options.Decryption.MessageCrypto == nil {
		messageCrypto, err := crypto.NewDefaultMessageCrypto("decrypt",
			false,
			client.log.SubLogger(log.Fields{"topic": topics}))
		if err != nil {
			return err
		}
		options.Decryption.MessageCrypto = messageCrypto
	}
	return nil
}
