package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPersistence(t *testing.T) {
	os.RemoveAll("data_test")
	os.MkdirAll("data_test", 0755)

	b1 := newTestBroker()

	// 发 3 条
	for i := 0; i < 3; i++ {
		_, err := b1.Publish("persist", "msg")
		if err != nil {
			t.Fatal(err)
		}
	}

	// 模拟重启：新建 Broker，loadFromDisk
	b2 := newTestBroker()
	if err := b2.loadFromDisk(); err != nil {
		t.Fatal(err)
	}

	// 验证数据还在
	msgs, next, err := b2.Consume("persist", "default")
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 3 {
		t.Fatalf("期望 3 条，实际 %d", len(msgs))
	}
	if next != 3 {
		t.Fatalf("期望 nextOffset = 3，实际 %d", next)
	}
}

func TestAckPersistence(t *testing.T) {
	os.RemoveAll("data_test")
	os.MkdirAll("data_test", 0755)

	// 第一个 Broker：发 3 条，ACK 前两条
	b1 := newTestBroker()
	for i := 0; i < 3; i++ {
		if _, err := b1.Publish("ackp", "msg"); err != nil {
			t.Fatal(err)
		}
	}
	if err := b1.Ack("ackp", "default", 0); err != nil {
		t.Fatal(err)
	}
	if err := b1.Ack("ackp", "default", 1); err != nil {
		t.Fatal(err)
	}

	// 模拟重启：新建 Broker，loadFromDisk
	b2 := newTestBroker()
	if err := b2.loadFromDisk(); err != nil {
		t.Fatal(err)
	}

	// 应该只剩第 3 条（ID=2）未确认
	msgs, _, err := b2.Consume("ackp", "default")
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatalf("重启后期望 1 条未确认消息，实际 %d", len(msgs))
	}
	if msgs[0].ID != 2 {
		t.Errorf("期望 ID = 2，实际 %d", msgs[0].ID)
	}
}

func TestAckedSetPersistence(t *testing.T) {
	os.RemoveAll("data_test")
	os.MkdirAll("data_test", 0755)

	b1 := newTestBroker()

	// 1. 发 5 条消息（offset 0 到 4）
	for i := 0; i < 5; i++ {
		_, err := b1.Publish("persist_set", "msg")
		if err != nil {
			t.Fatal(err)
		}
	}

	// 2. 把这 5 条全部拉出来（此时它们都进入了 Pending）
	msgs, _, err := b1.Consume("persist_set", "group1")
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 5 {
		t.Fatalf("期望消费 5 条，实际 %d 条", len(msgs))
	}

	// 3. 乱序 ACK：只确认 0, 2, 4
	// 此时内存中：AckedOffset = 1，AckedSet = {2, 4}，Pending 里剩 {1, 3}
	if err := b1.Ack("persist_set", "group1", 0); err != nil {
		t.Fatal(err)
	}
	if err := b1.Ack("persist_set", "group1", 2); err != nil {
		t.Fatal(err)
	}
	if err := b1.Ack("persist_set", "group1", 4); err != nil {
		t.Fatal(err)
	}

	// 验证 b1 的内存状态是否正确（算是个双重检查）
	b1.Mu.RLock()
	t1 := b1.Topics["persist_set"]
	b1.Mu.RUnlock()
	t1.Mu.Lock()
	g1 := t1.GroupStates["group1"]
	if g1.AckedOffset != 1 {
		t.Fatalf("b1 期望 AckedOffset = 1，实际 = %d", g1.AckedOffset)
	}
	if len(g1.AckedSet) != 2 {
		t.Fatalf("b1 期望 AckedSet 有 2 个元素，实际 = %d", len(g1.AckedSet))
	}
	t1.Mu.Unlock()

	// 4. 模拟重启：新建 b2 并加载磁盘数据
	b2 := newTestBroker()
	if err := b2.loadFromDisk(); err != nil {
		t.Fatal(err)
	}

	// 验证 b2 恢复后的内存状态
	b2.Mu.RLock()
	t2 := b2.Topics["persist_set"]
	b2.Mu.RUnlock()
	t2.Mu.Lock()
	g2 := t2.GroupStates["group1"]
	if g2.AckedOffset != 1 {
		t.Errorf("b2 恢复期望 AckedOffset = 1，实际 = %d", g2.AckedOffset)
	}
	if !g2.AckedSet[2] || !g2.AckedSet[4] {
		t.Errorf("b2 恢复期望 AckedSet 包含 {2, 4}，实际为 %v", g2.AckedSet)
	}
	t2.Mu.Unlock()

	// 5. 【终极验证】再次消费
	// 因为 0,2,4 已经 ACK 并被持久化，1,3 在 b1 的 Pending 里但重启后 Pending 是空的，所以会被重新投递
	// 期望：只能拿到 offset 1 和 3 的消息
	msgs2, _, err := b2.Consume("persist_set", "group1")
	if err != nil {
		t.Fatal(err)
	}

	if len(msgs2) != 2 {
		t.Fatalf("重启后期望拿到 2 条未确认的消息，实际拿到 %d 条", len(msgs2))
	}
	if msgs2[0].ID != 1 || msgs2[1].ID != 3 {
		t.Errorf("期望重新拿到的消息 ID 是 1 和 3，实际是 %d 和 %d", msgs2[0].ID, msgs2[1].ID)
	}
}

func TestPublishUsesSegmentFileNameAndReloads(t *testing.T) {
	dir := t.TempDir()

	b1 := NewBroker(dir, time.Second, 100)
	if _, err := b1.Publish("A", "hello"); err != nil {
		t.Fatalf("Publish 失败: %v", err)
	}
	if _, err := b1.Publish("A", "world"); err != nil {
		t.Fatalf("Publish 失败: %v", err)
	}

	wantPath := segmentPath(dir, "A", 0)
	if _, err := os.Stat(wantPath); err != nil {
		t.Fatalf("期望段文件 %q 存在，实际: %v", wantPath, err)
	}

	// 模拟重启
	b2 := NewBroker(dir, time.Second, 100)
	if err := b2.loadFromDisk(); err != nil {
		t.Fatalf("loadFromDisk 失败: %v", err)
	}

	topic, ok := b2.Topics["A"]
	if !ok {
		t.Fatal("重启后找不到 topic A")
	}
	if topic.NextOffset != 2 {
		t.Errorf("重启后 NextOffset = %d, want 2", topic.NextOffset)
	}
	if len(topic.Segments) != 1 {
		t.Fatalf("重启后 Segments 长度 = %d, want 1", len(topic.Segments))
	}
	if topic.Segments[0].BaseOffset != 0 || topic.Segments[0].Path != wantPath {
		t.Errorf("重启后段信息 = %+v, want BaseOffset=0 Path=%q", topic.Segments[0], wantPath)
	}

	msgs, _, err := b2.Consume("A", "default")
	if err != nil {
		t.Fatalf("Consume 失败: %v", err)
	}
	if len(msgs) != 2 {
		t.Fatalf("重启后消费到 %d 条消息，want 2", len(msgs))
	}
	if msgs[0].Body != "hello" || msgs[1].Body != "world" {
		t.Errorf("重启后消息内容 = %q, %q", msgs[0].Body, msgs[1].Body)
	}
}

func TestLoadFromDiskLegacyLogName(t *testing.T) {
	dir := t.TempDir()

	msg := Message{
		ID:        0,
		Topic:     "A",
		Body:      "old",
		Timestamp: time.Now(),
	}
	data, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("json.Marshal 失败: %v", err)
	}
	legacyPath := filepath.Join(dir, "A.log")
	if err := os.WriteFile(legacyPath, append(data, '\n'), 0644); err != nil {
		t.Fatalf("写旧格式文件失败: %v", err)
	}

	b := NewBroker(dir, time.Second, 100)
	if err := b.loadFromDisk(); err != nil {
		t.Fatalf("loadFromDisk 失败: %v", err)
	}

	topic, ok := b.Topics["A"]
	if !ok {
		t.Fatal("旧格式文件应加载为 topic A")
	}
	if topic.NextOffset != 1 {
		t.Errorf("NextOffset = %d, want 1", topic.NextOffset)
	}
	if len(topic.Segments) != 1 {
		t.Fatalf("Segments 长度 = %d, want 1", len(topic.Segments))
	}
	if topic.Segments[0].BaseOffset != 0 || topic.Segments[0].Path != legacyPath {
		t.Errorf("旧格式段信息 = %+v, want BaseOffset=0 Path=%q", topic.Segments[0], legacyPath)
	}
	if len(topic.Messages) != 1 || topic.Messages[0].Body != "old" {
		t.Errorf("旧格式消息恢复错误: %+v", topic.Messages)
	}
}

func TestLoadFromDiskMultipleSegments(t *testing.T) {
	dir := t.TempDir()
	b1 := NewBroker(dir, time.Second, 100)
	b1.SegmentMaxBytes = 1 // 每条消息写完后，下一次发布都会触发滚段

	bodies := []string{"m0", "m1", "m2"}
	for _, body := range bodies {
		if _, err := b1.Publish("A", body); err != nil {
			t.Fatalf("Publish(%q) 失败: %v", body, err)
		}
	}

	// 制造 ACK 状态，验证 .meta 在多段场景下也能恢复
	if err := b1.Ack("A", "group1", 0); err != nil {
		t.Fatalf("Ack(0) 失败: %v", err)
	}
	if err := b1.Ack("A", "group1", 2); err != nil {
		t.Fatalf("Ack(2) 失败: %v", err)
	}

	b2 := NewBroker(dir, time.Second, 100)
	if err := b2.loadFromDisk(); err != nil {
		t.Fatalf("loadFromDisk 失败: %v", err)
	}

	topic, ok := b2.Topics["A"]
	if !ok {
		t.Fatal("重启后找不到 topic A")
	}
	if topic.NextOffset != 3 {
		t.Errorf("NextOffset = %d, want 3", topic.NextOffset)
	}
	if len(topic.Segments) != 3 {
		t.Fatalf("Segments 长度 = %d, want 3", len(topic.Segments))
	}
	for i, seg := range topic.Segments {
		wantBase := int64(i)
		if seg.BaseOffset != wantBase {
			t.Errorf("Segments[%d].BaseOffset = %d, want %d", i, seg.BaseOffset, wantBase)
		}
		wantPath := segmentPath(dir, "A", wantBase)
		if seg.Path != wantPath {
			t.Errorf("Segments[%d].Path = %q, want %q", i, seg.Path, wantPath)
		}
	}
	if len(topic.Messages) != 3 {
		t.Fatalf("Messages 长度 = %d, want 3", len(topic.Messages))
	}
	for i, msg := range topic.Messages {
		if msg.ID != int64(i) || msg.Body != bodies[i] {
			t.Errorf("Messages[%d] = (ID=%d, Body=%q), want (ID=%d, Body=%q)",
				i, msg.ID, msg.Body, i, bodies[i])
		}
	}

	g, ok := topic.GroupStates["group1"]
	if !ok {
		t.Fatal("重启后找不到 group1")
	}
	if g.AckedOffset != 1 {
		t.Errorf("AckedOffset = %d, want 1", g.AckedOffset)
	}
	if !g.AckedSet[2] {
		t.Errorf("AckedSet 应包含 2，实际 %v", g.AckedSet)
	}

	msgs, _, err := b2.Consume("A", "group1")
	if err != nil {
		t.Fatalf("Consume 失败: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("期望 Consume 返回 1 条，实际 %d", len(msgs))
	}
	if msgs[0].ID != 1 {
		t.Errorf("期望拿到 ID=1，实际 ID=%d", msgs[0].ID)
	}
}
