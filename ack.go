package main

import (
	"encoding/json"
	"fmt"
	"os"
)

func (b *Broker) BatchAck(topic, group string, offsets []int64) error {
	if len(offsets) == 0 {
		return nil
	}

	b.Mu.RLock()
	t, ok := b.Topics[topic]
	b.Mu.RUnlock()

	if !ok {
		return fmt.Errorf("不存在的 topic: %s", topic)
	}

	t.Mu.Lock()
	defer t.Mu.Unlock()

	g, ok := t.GroupStates[group]
	if !ok {
		g = t.newGroup()
		t.GroupStates[group] = g
	}

	for _, offset := range offsets {
		if offset < 0 || offset >= t.NextOffset {
			continue
		}
		g.AckedSet[offset] = true
		delete(g.Pending, offset)
	}

	newOffset := g.AckedOffset
	for g.AckedSet[newOffset] {
		delete(g.AckedSet, newOffset)
		newOffset++
	}

	metaData := MetaData{
		Groups: make(map[string]GroupMeta),
	}
	for name, gs := range t.GroupStates {
		var ackedSet []int64
		for k := range gs.AckedSet {
			ackedSet = append(ackedSet, k)
		}

		currentOffset := gs.AckedOffset
		if name == group {
			currentOffset = newOffset
		}

		metaData.Groups[name] = GroupMeta{
			Offset:   currentOffset,
			AckedSet: ackedSet,
		}
	}

	data, _ := json.Marshal(metaData)
	if err := os.WriteFile(t.MetaPath, data, 0644); err != nil {
		return err
	}

	g.AckedOffset = newOffset
	return nil
}

func (b *Broker) Ack(topic, group string, offset int64) error {
	b.Mu.RLock()
	t, ok := b.Topics[topic]
	b.Mu.RUnlock()
	if !ok {
		return fmt.Errorf("不存在的topic: %s", topic)
	}

	t.Mu.Lock()
	defer t.Mu.Unlock()

	g, ok := t.GroupStates[group]
	if !ok {
		g = t.newGroup()
		t.GroupStates[group] = g
	}

	if offset < 0 {
		return fmt.Errorf("无效的offset: %d", offset)
	}
	if offset >= t.NextOffset {
		return fmt.Errorf("过大的offset: %d", offset)
	}
	if offset < g.AckedOffset {
		return nil
	}

	g.AckedSet[offset] = true
	newOffset := g.AckedOffset
	for g.AckedSet[newOffset] {
		delete(g.AckedSet, newOffset)
		newOffset++
	}
	metaData := MetaData{
		Groups: make(map[string]GroupMeta),
	}
	for name, gs := range t.GroupStates {
		var ackedSet []int64
		for k := range gs.AckedSet {
			ackedSet = append(ackedSet, k)
		}

		currentOffset := gs.AckedOffset
		if name == group {
			currentOffset = newOffset
		}

		metaData.Groups[name] = GroupMeta{
			Offset:   currentOffset,
			AckedSet: ackedSet,
		}
	}

	data, _ := json.Marshal(metaData)
	if err := os.WriteFile(t.MetaPath, data, 0644); err != nil {
		return err
	}
	g.AckedOffset = newOffset
	delete(g.Pending, offset) //已处理，从队列中删除
	return nil
}
