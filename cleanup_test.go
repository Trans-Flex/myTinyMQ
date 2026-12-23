package main

import (
	"os"
	"testing"
	"time"
)

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func TestCleanupDeletesOldSegments(t *testing.T) {
	dir := t.TempDir()
	b := NewBroker(dir, time.Minute, 100)
	b.SegmentMaxBytes = 1

	for i := 0; i < 5; i++ {
		if _, err := b.Publish("A", "msg"); err != nil {
			t.Fatalf("Publish 第 %d 条失败: %v", i, err)
		}
	}

	// g1 拉取全部，只 ACK 前 3 条（offset 0、1、2）
	if _, _, err := b.Consume("A", "g1"); err != nil {
		t.Fatalf("Consume 失败: %v", err)
	}
	for i := int64(0); i < 3; i++ {
		if err := b.Ack("A", "g1", i); err != nil {
			t.Fatalf("Ack(%d) 失败: %v", i, err)
		}
	}

	b.cleanup()

	topic := b.Topics["A"]
	if len(topic.Segments) != 2 {
		t.Fatalf("清理后 Segments 长度 = %d, want 2", len(topic.Segments))
	}
	if topic.FirstOffset() != 3 {
		t.Errorf("FirstOffset = %d, want 3", topic.FirstOffset())
	}
	for i, seg := range topic.Segments {
		wantBase := int64(3 + i)
		if seg.BaseOffset != wantBase {
			t.Errorf("Segments[%d].BaseOffset = %d, want %d", i, seg.BaseOffset, wantBase)
		}
	}

	for base := int64(0); base < 3; base++ {
		if fileExists(segmentPath(dir, "A", base)) {
			t.Errorf("旧段文件 base=%d 应该已被删除", base)
		}
	}
	for base := int64(3); base < 5; base++ {
		if !fileExists(segmentPath(dir, "A", base)) {
			t.Errorf("段文件 base=%d 应该保留", base)
		}
	}

	if len(topic.Messages) != 2 {
		t.Fatalf("清理后 Messages 长度 = %d, want 2", len(topic.Messages))
	}
	if topic.Messages[0].ID != 3 || topic.Messages[1].ID != 4 {
		t.Errorf("清理后消息 ID = %d, %d, want 3, 4", topic.Messages[0].ID, topic.Messages[1].ID)
	}

	// 清理后新建的组应该从 FirstOffset 开始消费
	msgs, _, err := b.Consume("A", "g2")
	if err != nil {
		t.Fatalf("Consume(g2) 失败: %v", err)
	}
	if len(msgs) != 2 || msgs[0].ID != 3 || msgs[1].ID != 4 {
		t.Errorf("新组消费到 %d 条，want ID 3、4", len(msgs))
	}
}

func TestCleanupRespectsSlowestGroup(t *testing.T) {
	dir := t.TempDir()
	b := NewBroker(dir, time.Minute, 100)
	b.SegmentMaxBytes = 1

	for i := 0; i < 3; i++ {
		if _, err := b.Publish("A", "msg"); err != nil {
			t.Fatalf("Publish 第 %d 条失败: %v", i, err)
		}
	}

	// groupA 全部 ACK，groupB 只 ACK offset 0
	for i := int64(0); i < 3; i++ {
		if err := b.Ack("A", "groupA", i); err != nil {
			t.Fatalf("groupA Ack(%d) 失败: %v", i, err)
		}
	}
	if err := b.Ack("A", "groupB", 0); err != nil {
		t.Fatalf("groupB Ack(0) 失败: %v", err)
	}

	b.cleanup()

	topic := b.Topics["A"]
	if len(topic.Segments) != 2 {
		t.Fatalf("清理后 Segments 长度 = %d, want 2", len(topic.Segments))
	}
	if topic.FirstOffset() != 1 {
		t.Errorf("FirstOffset = %d, want 1（受最慢的 groupB 限制）", topic.FirstOffset())
	}
	if fileExists(segmentPath(dir, "A", 0)) {
		t.Error("段 base=0 应该被删除")
	}
	if !fileExists(segmentPath(dir, "A", 1)) || !fileExists(segmentPath(dir, "A", 2)) {
		t.Error("段 base=1、2 应该保留")
	}
}

func TestCleanupKeepsActiveSegmentWhenAllAcked(t *testing.T) {
	dir := t.TempDir()
	b := NewBroker(dir, time.Minute, 100)
	b.SegmentMaxBytes = 1

	for i := 0; i < 3; i++ {
		if _, err := b.Publish("A", "msg"); err != nil {
			t.Fatalf("Publish 第 %d 条失败: %v", i, err)
		}
	}
	for i := int64(0); i < 3; i++ {
		if err := b.Ack("A", "default", i); err != nil {
			t.Fatalf("Ack(%d) 失败: %v", i, err)
		}
	}

	b.cleanup()

	topic := b.Topics["A"]
	if len(topic.Segments) != 1 {
		t.Fatalf("Segments 长度 = %d, want 1（最后一个活跃段必须保留）", len(topic.Segments))
	}
	if topic.FirstOffset() != 2 {
		t.Errorf("FirstOffset = %d, want 2", topic.FirstOffset())
	}
	if fileExists(segmentPath(dir, "A", 0)) || fileExists(segmentPath(dir, "A", 1)) {
		t.Error("段 base=0、1 应该被删除")
	}
	if !fileExists(segmentPath(dir, "A", 2)) {
		t.Error("活跃段 base=2 必须保留")
	}
	if len(topic.Messages) != 1 || topic.Messages[0].ID != 2 {
		t.Errorf("Messages 应为 1 条 ID=2，实际 %+v", topic.Messages)
	}
}

func TestCleanupNoGroupsNoDelete(t *testing.T) {
	dir := t.TempDir()
	b := NewBroker(dir, time.Minute, 100)
	b.SegmentMaxBytes = 1

	for i := 0; i < 3; i++ {
		if _, err := b.Publish("A", "msg"); err != nil {
			t.Fatalf("Publish 第 %d 条失败: %v", i, err)
		}
	}

	// 没有任何消费者组，不应该删除任何段
	b.cleanup()

	topic := b.Topics["A"]
	if len(topic.Segments) != 3 {
		t.Fatalf("无组时 Segments 长度 = %d, want 3", len(topic.Segments))
	}
	if len(topic.Messages) != 3 {
		t.Errorf("无组时 Messages 长度 = %d, want 3", len(topic.Messages))
	}
}

func TestLoadFromDiskAfterCleanup(t *testing.T) {
	dir := t.TempDir()
	b1 := NewBroker(dir, time.Minute, 100)
	b1.SegmentMaxBytes = 1

	for i := 0; i < 5; i++ {
		if _, err := b1.Publish("A", "msg"); err != nil {
			t.Fatalf("Publish 第 %d 条失败: %v", i, err)
		}
	}
	for i := int64(0); i < 3; i++ {
		if err := b1.Ack("A", "group1", i); err != nil {
			t.Fatalf("Ack(%d) 失败: %v", i, err)
		}
	}
	b1.cleanup()

	b2 := NewBroker(dir, time.Minute, 100)
	if err := b2.loadFromDisk(); err != nil {
		t.Fatalf("loadFromDisk 失败: %v", err)
	}

	topic, ok := b2.Topics["A"]
	if !ok {
		t.Fatal("重启后找不到 topic A")
	}
	if topic.NextOffset != 5 {
		t.Errorf("NextOffset = %d, want 5", topic.NextOffset)
	}
	if len(topic.Segments) != 2 {
		t.Fatalf("Segments 长度 = %d, want 2", len(topic.Segments))
	}
	if topic.FirstOffset() != 3 {
		t.Errorf("FirstOffset = %d, want 3", topic.FirstOffset())
	}
	if len(topic.Messages) != 2 {
		t.Fatalf("Messages 长度 = %d, want 2", len(topic.Messages))
	}
	if topic.Messages[0].ID != 3 || topic.Messages[1].ID != 4 {
		t.Errorf("重启后消息 ID = %d, %d, want 3, 4", topic.Messages[0].ID, topic.Messages[1].ID)
	}

	g1, ok := topic.GroupStates["group1"]
	if !ok {
		t.Fatal("重启后找不到 group1")
	}
	if g1.AckedOffset != 3 {
		t.Errorf("group1 AckedOffset = %d, want 3", g1.AckedOffset)
	}

	// 重启后新建的组也应该从 FirstOffset 开始
	msgs, _, err := b2.Consume("A", "group2")
	if err != nil {
		t.Fatalf("Consume(group2) 失败: %v", err)
	}
	if len(msgs) != 2 || msgs[0].ID != 3 || msgs[1].ID != 4 {
		t.Errorf("重启后新组消费到 %d 条，want ID 3、4", len(msgs))
	}

	// 清理后继续发布，消息和切片下标仍然对齐
	msg, err := b2.Publish("A", "msg5")
	if err != nil {
		t.Fatalf("Publish 失败: %v", err)
	}
	if msg.ID != 5 {
		t.Errorf("新消息 ID = %d, want 5", msg.ID)
	}
	if len(topic.Messages) != 3 || topic.Messages[2].ID != 5 {
		t.Errorf("发布后 Messages 长度 = %d, want 3 且最后一条 ID=5", len(topic.Messages))
	}
}
