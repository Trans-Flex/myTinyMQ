package main

import (
	"log"
	"math"
	"os"
	"time"
)

func (b *Broker) cleanup() {
	b.Mu.RLock()
	topics := make([]*Topic, 0, len(b.Topics))
	for _, t := range b.Topics {
		topics = append(topics, t)
	}
	b.Mu.RUnlock()

	for _, t := range topics {
		t.Mu.Lock()
		var minAcked int64 = math.MaxInt64
		hasGroup := false
		for _, g := range t.GroupStates {
			hasGroup = true
			minAcked = min(minAcked, g.AckedOffset)
		}
		if hasGroup {
			t.cleanOldSegments(minAcked)
		}
		t.Mu.Unlock()
	}
}

func (t *Topic) cleanOldSegments(minAcked int64) {
	i := 0
	oldFirst := t.Segments[0].BaseOffset
	for ; i < len(t.Segments)-1; i++ {
		if t.Segments[i+1].BaseOffset <= minAcked {
			if err := os.Remove(t.Segments[i].Path); err != nil && !os.IsNotExist(err) {
				log.Printf("删除段 %s 失败: %v", t.Segments[i].Path, err)
				break
			}

		} else {
			break
		}
	}
	if i == 0 {
		return
	}
	t.Segments = t.Segments[i:]
	newFirst := t.Segments[0].BaseOffset
	drop := int(newFirst - oldFirst)
	if drop > 0 && drop <= len(t.Messages) {
		t.Messages = append([]Message{}, t.Messages[drop:]...)
	}
}

func (b *Broker) startCleanupLoop() {
	go func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for range ticker.C {
			b.cleanup()
		}
	}()
}
