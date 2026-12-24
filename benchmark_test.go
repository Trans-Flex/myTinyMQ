package main

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// 压测说明（避免数据和结论不可复现）：
//
// 本文件只测进程内 Broker API，不包含 TCP 网络收发、客户端 JSON 编解码。
// 当前实现没有 fsync，因此结果代表「写入 page cache」的性能，不代表掉电持久化性能。
//
//   - BenchmarkPublish：每次操作一次 Publish；包含 JSON 编码、打开/追加/关闭文件、
//     段大小检查、内存 Messages 追加；默认 SegmentMaxBytes=1MB（滚段开销也算在内）。
//   - BenchmarkConsume：每次操作一次 Consume + Ack（BatchSize=1）；setup 阶段
//     预先写入 b.N 条消息，不计入耗时。包含每次 Ack 的 .meta 覆盖写，不包含消费者业务处理。
//   - BenchmarkLoadFromDisk：每次操作重启加载 10000 条消息（约 2 个段）的全部扫描开销。
//
// 复现命令（不要加 -race，race 会明显改变数字）：
//
//	go test -run '^$' -bench . -benchmem -count=3
//
// 建议在空闲、接通电源的机器上执行，记录 go version、CPU、OS，
// 多跑几次取中位数；不要用单次结果直接写进简历。

func BenchmarkPublish(b *testing.B) {
	for _, size := range []int{128, 1024} {
		b.Run(fmt.Sprintf("body=%dB", size), func(b *testing.B) {
			br := NewBroker(b.TempDir(), time.Minute, 100)
			body := strings.Repeat("x", size)

			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				if _, err := br.Publish("bench", body); err != nil {
					b.Fatalf("Publish 失败: %v", err)
				}
			}
		})
	}
}

func BenchmarkConsume(b *testing.B) {
	const bodySize = 128
	body := strings.Repeat("x", bodySize)

	// 预先写入 b.N 条消息，这部分不计入 Consume 耗时
	br := NewBroker(b.TempDir(), time.Minute, 100)
	br.BatchSize = 1
	for i := 0; i < b.N; i++ {
		if _, err := br.Publish("bench", body); err != nil {
			b.Fatalf("setup Publish 失败: %v", err)
		}
	}

	b.ReportAllocs()
	b.SetBytes(int64(bodySize))
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		msgs, _, err := br.Consume("bench", "g1")
		if err != nil {
			b.Fatalf("Consume 失败: %v", err)
		}
		if len(msgs) != 1 {
			b.Fatalf("期望 1 条消息，实际 %d 条", len(msgs))
		}
		if err := br.Ack("bench", "g1", msgs[0].ID); err != nil {
			b.Fatalf("Ack 失败: %v", err)
		}
	}
}

func BenchmarkLoadFromDisk(b *testing.B) {
	const (
		msgCount = 10000
		bodySize = 128
	)
	dir := b.TempDir()
	br := NewBroker(dir, time.Minute, 100)
	body := strings.Repeat("x", bodySize)
	for i := 0; i < msgCount; i++ {
		if _, err := br.Publish("bench", body); err != nil {
			b.Fatalf("setup Publish 第 %d 条失败: %v", i, err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		loaded := NewBroker(dir, time.Minute, 100)
		if err := loaded.loadFromDisk(); err != nil {
			b.Fatalf("loadFromDisk 失败: %v", err)
		}
	}
}
