// dlt-seed writes N valid order.placed events straight onto order.placed-dlt with the same headers the
// ledger's DeadLetterPublishingRecoverer adds. Used only to benchmark replay (1 vs 8 workers) and to prove
// that replays never create duplicate ledger postings.
//
//	dlt-seed -brokers kafka:29092 -n 2000 [-invalid 5]
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	brokers := flag.String("brokers", "localhost:9092", "comma-separated brokers")
	topic := flag.String("topic", "order.placed-dlt", "dead-letter topic")
	n := flag.Int("n", 1000, "valid events to write")
	invalid := flag.Int("invalid", 0, "extra poison-pill records to write")
	flag.Parse()

	w := &kafka.Writer{
		Addr:         kafka.TCP(strings.Split(*brokers, ",")...),
		Topic:        *topic,
		Balancer:     &kafka.Murmur2Balancer{},
		RequiredAcks: kafka.RequireAll,
		BatchSize:    500,
		BatchTimeout: 10 * time.Millisecond,
	}
	defer w.Close()

	msgs := make([]kafka.Message, 0, *n+*invalid)
	for i := 0; i < *n; i++ {
		eventID := uuid()
		userID := hexID(12)
		qty := 1 + i%3
		payload, _ := json.Marshal(map[string]any{
			"eventId":       eventID,
			"eventType":     "order.placed",
			"schemaVersion": 1,
			"orderId":       hexID(12),
			"userId":        userID,
			"items":         []map[string]any{{"productId": hexID(12), "quantity": qty, "unitPrice": "10.00"}},
			"totalPrice":    fmt.Sprintf("%d.00", 10*qty),
			"currency":      "USD",
			"createdAt":     time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		})
		msgs = append(msgs, kafka.Message{
			Key:   []byte(userID),
			Value: payload,
			Headers: dltHeaders(eventID, "org.springframework.dao.DataAccessResourceFailureException",
				"seeded: ledger database unavailable"),
		})
	}
	for i := 0; i < *invalid; i++ {
		msgs = append(msgs, kafka.Message{
			Key:     []byte("poison"),
			Value:   []byte(`{"corrupt":true}`),
			Headers: dltHeaders("", "com.shopify.ledger.event.InvalidEventException", "seeded: schema_violation"),
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for start := 0; start < len(msgs); start += 500 {
		end := min(start+500, len(msgs))
		if err := w.WriteMessages(ctx, msgs[start:end]...); err != nil {
			log.Fatalf("write: %v", err)
		}
	}
	fmt.Printf("seeded %d valid + %d invalid records onto %s\n", *n, *invalid, *topic)
}

func dltHeaders(eventID, fqcn, msg string) []kafka.Header {
	h := []kafka.Header{
		{Key: "content-type", Value: []byte("application/json")},
		{Key: "kafka_dlt-original-topic", Value: []byte("order.placed-retry-4")},
		{Key: "kafka_dlt-exception-fqcn", Value: []byte(fqcn)},
		{Key: "kafka_dlt-exception-message", Value: []byte(msg)},
	}
	if eventID != "" {
		h = append(h, kafka.Header{Key: "event-id", Value: []byte(eventID)})
	}
	return h
}

func hexID(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func uuid() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}
