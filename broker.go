package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
)

type Broker struct {
	Topics          map[string]*Topic
	Mu              sync.RWMutex
	DataDir         string
	DeliveryTimeout time.Duration
	BatchSize       int64
	SegmentMaxBytes int64
}

func NewBroker(dataDir string, deliveryTimeout time.Duration, batchSize int64) *Broker {
	os.MkdirAll(dataDir, 0755)
	broker := &Broker{
		Topics:          make(map[string]*Topic),
		DataDir:         dataDir,
		DeliveryTimeout: deliveryTimeout,
		BatchSize:       batchSize,
		SegmentMaxBytes: 1 << 20, //1MB size
	}
	return broker
}

func (b *Broker) Publish(topic string, body string) (Message, error) {
	b.Mu.RLock()
	t, ok := b.Topics[topic]
	b.Mu.RUnlock()
	if !ok {
		b.Mu.Lock()
		t, ok = b.Topics[topic]
		if !ok {
			t = NewTopic(topic, b.DataDir)
			b.Topics[topic] = t
		}
		b.Mu.Unlock()
	}

	t.Mu.Lock()
	defer t.Mu.Unlock()

	if b.SegmentMaxBytes > 0 {
		info, err := os.Stat(t.CurrentSegment().Path)
		if err == nil && info.Size() >= b.SegmentMaxBytes {
			t.addSegment()
		}
	}

	msg := Message{
		ID:        t.NextOffset,
		Topic:     topic,
		Body:      body,
		Timestamp: time.Now(),
	}

	f, err := os.OpenFile(t.CurrentSegment().Path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return Message{}, err
	}
	defer f.Close()

	encoder := json.NewEncoder(f)
	err = encoder.Encode(msg)
	if err != nil {
		return Message{}, err
	}

	t.Messages = append(t.Messages, msg)
	t.NextOffset++

	return msg, nil
}

func (b *Broker) Consume(topic, group string) ([]Message, int64, error) {
	b.Mu.RLock()
	t, ok := b.Topics[topic]
	b.Mu.RUnlock()
	if !ok {
		return []Message{}, 0, fmt.Errorf("不存在的topic")
	}

	t.Mu.Lock()
	defer t.Mu.Unlock()

	g, ok := t.GroupStates[group]
	if !ok {
		g = t.newGroup()
		t.GroupStates[group] = g
	}

	start := g.AckedOffset
	if start >= t.NextOffset {
		return []Message{}, t.NextOffset, nil
	}
	if start < t.FirstOffset() {
		start = t.FirstOffset()
	}

	now := time.Now()
	var result []Message

	var count int64 = 0
	for i := start; i < t.NextOffset && count < b.BatchSize; i++ {
		msg := t.Messages[i-t.FirstOffset()]
		if g.AckedSet[msg.ID] {
			continue
		}
		if deliveredAt, ok := g.Pending[msg.ID]; ok && now.Sub(deliveredAt) < b.DeliveryTimeout {
			continue
		}
		result = append(result, msg)
		g.Pending[msg.ID] = now
		count++
	}

	return result, t.NextOffset, nil
}
