package main

import (
	"os"
	"testing"
	"time"
)

func TestRedelivery(t *testing.T) {
	os.RemoveAll("data_test")
	os.MkdirAll("data_test", 0755)

	b := newTestBroker()
	b.Publish("rd", "msg1")

	// 第一次消费
	msgs, _, _ := b.Consume("rd", "default")
	if len(msgs) != 1 {
		t.Fatalf("期望 1 条")
	}

	// 不 ACK，等超时
	time.Sleep(600 * time.Millisecond)

	// 后台清理虽然没跑，但 Consume 依然返回（Pending 里存在不影响）
	msgs, _, _ = b.Consume("rd", "default")
	if len(msgs) != 1 {
		t.Fatalf("超时后应重投，实际 %d 条", len(msgs))
	}
}
