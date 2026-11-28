package dlt

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaSource reads the DLT partition by partition, from the first offset up to the high-water mark seen
// when the call started. It never commits offsets (no consumer group), so listing has no side effects.
type KafkaSource struct {
	Brokers      []string
	Topic        string // order.placed-dlt
	DefaultTopic string // used when a record has no original-topic header
}

func (k *KafkaSource) partitions(ctx context.Context) ([]int, error) {
	conn, err := kafka.DialContext(ctx, "tcp", k.Brokers[0])
	if err != nil {
		return nil, fmt.Errorf("dial kafka: %w", err)
	}
	defer conn.Close()
	parts, err := conn.ReadPartitions(k.Topic)
	if err != nil {
		return nil, fmt.Errorf("read partitions of %s: %w", k.Topic, err)
	}
	ids := make([]int, 0, len(parts))
	for _, p := range parts {
		ids = append(ids, p.ID)
	}
	sort.Ints(ids)
	return ids, nil
}

// bounds returns [first, high) for one partition.
func (k *KafkaSource) bounds(ctx context.Context, partition int) (int64, int64, error) {
	conn, err := kafka.DialLeader(ctx, "tcp", k.Brokers[0], k.Topic, partition)
	if err != nil {
		return 0, 0, fmt.Errorf("dial leader %s/%d: %w", k.Topic, partition, err)
	}
	defer conn.Close()
	return conn.ReadOffsets()
}

func (k *KafkaSource) readRange(ctx context.Context, partition int, from, to int64, limit int) ([]Message, error) {
	if from >= to || limit <= 0 {
		return nil, nil
	}
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   k.Brokers,
		Topic:     k.Topic,
		Partition: partition,
		MinBytes:  1,
		MaxBytes:  10 << 20,
		MaxWait:   250 * time.Millisecond,
	})
	defer r.Close()
	if err := r.SetOffset(from); err != nil {
		return nil, err
	}
	var out []Message
	for len(out) < limit {
		km, err := r.FetchMessage(ctx)
		if err != nil {
			return out, fmt.Errorf("read %s/%d: %w", k.Topic, partition, err)
		}
		if km.Offset >= to {
			break
		}
		out = append(out, FromKafka(km, k.DefaultTopic))
		if km.Offset >= to-1 {
			break
		}
	}
	return out, nil
}

// List returns up to limit DLT messages (limit <= 0 means all), ordered by partition then offset.
func (k *KafkaSource) List(ctx context.Context, limit int) ([]Message, error) {
	parts, err := k.partitions(ctx)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = int(^uint(0) >> 1)
	}
	var all []Message
	for _, p := range parts {
		first, high, err := k.bounds(ctx, p)
		if err != nil {
			return nil, err
		}
		msgs, err := k.readRange(ctx, p, first, high, limit-len(all))
		all = append(all, msgs...)
		if err != nil {
			return all, err
		}
		if len(all) >= limit {
			break
		}
	}
	return all, nil
}

// Get reads exactly one DLT record.
func (k *KafkaSource) Get(ctx context.Context, partition int, offset int64) (Message, error) {
	first, high, err := k.bounds(ctx, partition)
	if err != nil {
		var kerr kafka.Error
		if errors.As(err, &kerr) && kerr == kafka.UnknownTopicOrPartition {
			return Message{}, ErrNotFound
		}
		return Message{}, err
	}
	if offset < first || offset >= high {
		return Message{}, ErrNotFound
	}
	msgs, err := k.readRange(ctx, partition, offset, offset+1, 1)
	if err != nil {
		return Message{}, err
	}
	if len(msgs) == 0 || msgs[0].Offset != offset {
		return Message{}, ErrNotFound // offset was a gap (e.g. compacted)
	}
	return msgs[0], nil
}

// KafkaPublisher writes replays with acks=all and the murmur2 partitioner (same key->partition mapping as
// the Node relay and the Java clients).
type KafkaPublisher struct {
	w        *kafka.Writer
	dltTopic string
}

func NewKafkaPublisher(brokers []string, dltTopic string) *KafkaPublisher {
	return &KafkaPublisher{
		dltTopic: dltTopic,
		w: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Balancer:     &kafka.Murmur2Balancer{},
			RequiredAcks: kafka.RequireAll,
			// Each Publish is a synchronous WriteMessages call. A short batch timeout keeps a single
			// worker from waiting the default 1s per message, while concurrent workers still share batches.
			BatchTimeout:           2 * time.Millisecond,
			BatchSize:              100,
			AllowAutoTopicCreation: false,
		},
	}
}

func (p *KafkaPublisher) Publish(ctx context.Context, m Message) error {
	return p.w.WriteMessages(ctx, BuildReplay(m, p.dltTopic))
}

func (p *KafkaPublisher) Close() error { return p.w.Close() }
