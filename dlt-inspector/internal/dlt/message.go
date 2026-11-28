// Package dlt holds the dead-letter domain: what a DLT record looks like, how it is turned back into a
// publishable order.placed record, and the worker pool that replays many of them.
package dlt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

// Header names written by Spring Kafka's DeadLetterPublishingRecoverer (ledger-service @RetryableTopic).
// Both the current "kafka_dlt-*" and the older "kafka_*" spellings are accepted.
var (
	originalTopicHeaders = []string{"kafka_dlt-original-topic", "kafka_original-topic"}
	exceptionMsgHeaders  = []string{"kafka_dlt-exception-message", "kafka_exception-message"}
	exceptionFqcnHeaders = []string{"kafka_dlt-exception-fqcn", "kafka_exception-fqcn"}
)

// IdempotencyHeader is set by the Node outbox relay. The ledger de-duplicates on the same value
// (ledger_entry.event_id PRIMARY KEY + INSERT ... ON CONFLICT DO NOTHING), so a replay must keep it unchanged.
const IdempotencyHeader = "event-id"

// RedrivenFromHeader records where a replayed record came from (<dlt>:<partition>:<offset>).
const RedrivenFromHeader = "redriven-from"

var ErrNotFound = errors.New("dlt message not found")

// retrySuffix: with retry topics the recoverer reports the last retry topic (order.placed-retry-4) as the
// original; replay must go to the main topic instead.
var retrySuffix = regexp.MustCompile(`-retry(-\d+)?$`)

// Message is one record on the dead-letter topic.
type Message struct {
	ID             string         `json:"id"` // "<partition>-<offset>"
	Partition      int            `json:"partition"`
	Offset         int64          `json:"offset"`
	Key            string         `json:"key"`
	EventID        string         `json:"eventId,omitempty"`
	OriginalTopic  string         `json:"originalTopic"`
	ErrorReason    string         `json:"errorReason"`
	ErrorClass     string         `json:"errorClass,omitempty"`
	DeadLetteredAt time.Time      `json:"deadLetteredAt"`
	AgeSeconds     float64        `json:"ageSeconds"`
	Replayable     bool           `json:"replayable"` // structurally an order.placed event or a meter reading
	Value          []byte         `json:"-"`
	Headers        []kafka.Header `json:"-"`
}

// Source reads the dead-letter topic.
type Source interface {
	List(ctx context.Context, limit int) ([]Message, error)
	Get(ctx context.Context, partition int, offset int64) (Message, error)
}

// Publisher re-publishes one DLT message to its original topic.
type Publisher interface {
	Publish(ctx context.Context, m Message) error
}

func MessageID(partition int, offset int64) string {
	return fmt.Sprintf("%d-%d", partition, offset)
}

// ParseID parses "<partition>-<offset>".
func ParseID(id string) (int, int64, error) {
	p, o, ok := strings.Cut(id, "-")
	if !ok {
		return 0, 0, fmt.Errorf("id %q must be <partition>-<offset>", id)
	}
	partition, err := strconv.Atoi(p)
	if err != nil || partition < 0 {
		return 0, 0, fmt.Errorf("bad partition in id %q", id)
	}
	offset, err := strconv.ParseInt(o, 10, 64)
	if err != nil || offset < 0 {
		return 0, 0, fmt.Errorf("bad offset in id %q", id)
	}
	return partition, offset, nil
}

// FromKafka converts a raw DLT record.
func FromKafka(km kafka.Message, defaultTopic string) Message {
	m := Message{
		ID:             MessageID(km.Partition, km.Offset),
		Partition:      km.Partition,
		Offset:         km.Offset,
		Key:            string(km.Key),
		OriginalTopic:  OriginalTopic(km.Headers, defaultTopic),
		ErrorReason:    header(km.Headers, exceptionMsgHeaders...),
		ErrorClass:     header(km.Headers, exceptionFqcnHeaders...),
		DeadLetteredAt: km.Time,
		Replayable:     LooksReplayable(km.Value),
		Value:          km.Value,
		Headers:        km.Headers,
	}
	m.EventID = IdempotencyKey(m)
	return m
}

// OriginalTopic is the topic to replay to: the recorded original topic without any -retry-N suffix.
func OriginalTopic(headers []kafka.Header, defaultTopic string) string {
	t := retrySuffix.ReplaceAllString(header(headers, originalTopicHeaders...), "")
	if t == "" {
		return defaultTopic
	}
	return t
}

// IdempotencyKey returns the original event-id header, falling back to the eventId inside the payload.
func IdempotencyKey(m Message) string {
	if v := header(m.Headers, IdempotencyHeader); v != "" {
		return v
	}
	var body struct {
		EventID string `json:"eventId"`
		MeterID string `json:"meterId"`
		TS      string `json:"ts"`
	}
	if json.Unmarshal(m.Value, &body) == nil {
		if body.EventID != "" {
			return body.EventID
		}
		// Meter readings have no event id: (meterId, ts) is their natural idempotency key in the metering store.
		if body.MeterID != "" && body.TS != "" {
			return body.MeterID + "@" + body.TS
		}
	}
	return ""
}

// LooksReplayable is true for records of either pipeline this tool serves: order.placed events and meter readings.
func LooksReplayable(value []byte) bool {
	return LooksLikeOrderPlaced(value) || LooksLikeMeterReading(value)
}

// LooksLikeMeterReading: structurally a meter reading (what metering-service would accept). A reading that was
// dead-lettered for a database failure is valid and can be replayed; a truncated or non-numeric one cannot.
func LooksLikeMeterReading(value []byte) bool {
	var e struct {
		MeterID *string  `json:"meterId"`
		TS      *string  `json:"ts"`
		Kwh     *float64 `json:"kwh"`
		Voltage *float64 `json:"voltage"`
	}
	if len(value) == 0 || json.Unmarshal(value, &e) != nil {
		return false
	}
	return e.MeterID != nil && e.TS != nil && e.Kwh != nil && e.Voltage != nil
}

// LooksLikeOrderPlaced mirrors scripts/dlt-redrive.mjs: poison pills (bad JSON, {"corrupt":true}) are not
// replayed by default because they would only go straight back to the DLT.
func LooksLikeOrderPlaced(value []byte) bool {
	var e struct {
		EventID *string           `json:"eventId"`
		OrderID *string           `json:"orderId"`
		UserID  *string           `json:"userId"`
		Items   []json.RawMessage `json:"items"`
	}
	if len(value) == 0 || json.Unmarshal(value, &e) != nil {
		return false
	}
	return e.EventID != nil && e.OrderID != nil && e.UserID != nil && len(e.Items) > 0
}

// BuildReplay turns a DLT message back into the record the producer originally sent: same key, same value
// (so the same eventId) and the same non-Spring headers. Spring's kafka_* headers are dropped and a
// redriven-from header is added. The event-id header is always present so the ledger de-duplicates the replay.
func BuildReplay(m Message, dltTopic string) kafka.Message {
	headers := make([]kafka.Header, 0, len(m.Headers)+2)
	hasEventID := false
	for _, h := range m.Headers {
		if strings.HasPrefix(h.Key, "kafka_") || h.Key == RedrivenFromHeader {
			continue
		}
		if h.Key == IdempotencyHeader {
			hasEventID = true
		}
		headers = append(headers, h)
	}
	if !hasEventID && m.EventID != "" {
		headers = append(headers, kafka.Header{Key: IdempotencyHeader, Value: []byte(m.EventID)})
	}
	headers = append(headers, kafka.Header{
		Key:   RedrivenFromHeader,
		Value: []byte(fmt.Sprintf("%s:%d:%d", dltTopic, m.Partition, m.Offset)),
	})
	var key []byte
	if m.Key != "" {
		key = []byte(m.Key)
	}
	return kafka.Message{Topic: m.OriginalTopic, Key: key, Value: m.Value, Headers: headers}
}

func header(headers []kafka.Header, names ...string) string {
	for _, name := range names {
		for i := len(headers) - 1; i >= 0; i-- { // last wins, like Headers.lastHeader in Java
			if headers[i].Key == name {
				return string(headers[i].Value)
			}
		}
	}
	return ""
}
