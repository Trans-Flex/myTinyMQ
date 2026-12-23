package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSegmentPath(t *testing.T) {
	cases := []struct {
		name     string
		topic    string
		base     int64
		wantName string
	}{
		{"base 0", "A", 0, "A-0000000000.log"},
		{"补零", "A", 42, "A-0000000042.log"},
		{"四位数", "A", 1000, "A-0000001000.log"},
		{"十位边界", "A", 1234567890, "A-1234567890.log"},
		{"topic 含横杠", "my-topic", 0, "my-topic-0000000000.log"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := segmentPath("data", tc.topic, tc.base)
			want := filepath.Join("data", tc.wantName)
			if got != want {
				t.Errorf("segmentPath(%q, %q, %d) = %q, want %q", "data", tc.topic, tc.base, got, want)
			}
		})
	}
}

func TestParseSegmentFileName(t *testing.T) {
	cases := []struct {
		name      string
		input     string
		wantTopic string
		wantBase  int64
		wantOK    bool
	}{
		{"正常", "A-0000000000.log", "A", 0, true},
		{"topic 含横杠", "my-topic-0000001000.log", "my-topic", 1000, true},
		{"旧格式", "A.log", "A", 0, true},
		{"错误后缀", "A.txt", "", 0, false},
		{"缺 base", "A-.log", "", 0, false},
		{"base 非数字", "A-abc.log", "", 0, false},
		{"短文件名", "x", "", 0, false},
		{"空字符串", "", "", 0, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotTopic, gotBase, gotOK := parseSegmentFileName(tc.input)
			if gotTopic != tc.wantTopic || gotBase != tc.wantBase || gotOK != tc.wantOK {
				t.Errorf("parseSegmentFileName(%q) = (%q, %d, %v), want (%q, %d, %v)",
					tc.input, gotTopic, gotBase, gotOK, tc.wantTopic, tc.wantBase, tc.wantOK)
			}
		})
	}
}

func TestParseSegmentFileNameRoundTrip(t *testing.T) {
	cases := []struct {
		topic string
		base  int64
	}{
		{"A", 0},
		{"my-topic", 0},
		{"orders", 1000},
		{"x-y-z", 1234567890},
	}

	for _, tc := range cases {
		name := filepath.Base(segmentPath("data", tc.topic, tc.base))
		gotTopic, gotBase, ok := parseSegmentFileName(name)
		if !ok {
			t.Fatalf("parseSegmentFileName(%q) 返回 ok=false，期望 true", name)
		}
		if gotTopic != tc.topic || gotBase != tc.base {
			t.Errorf("round trip (%q, %d) -> 文件名 %q -> (%q, %d)",
				tc.topic, tc.base, name, gotTopic, gotBase)
		}
	}
}

func TestNewTopicInitialSegment(t *testing.T) {
	topic := NewTopic("A", "data")

	if len(topic.Segments) != 1 {
		t.Fatalf("NewTopic 后 Segments 长度 = %d, want 1", len(topic.Segments))
	}
	seg := topic.Segments[0]
	if seg.BaseOffset != 0 {
		t.Errorf("第一个段 BaseOffset = %d, want 0", seg.BaseOffset)
	}
	wantPath := segmentPath("data", "A", 0)
	if seg.Path != wantPath {
		t.Errorf("第一个段 Path = %q, want %q", seg.Path, wantPath)
	}
	if topic.NextOffset != 0 {
		t.Errorf("NewTopic 后 NextOffset = %d, want 0", topic.NextOffset)
	}
	if topic.DataDir != "data" {
		t.Errorf("DataDir = %q, want %q", topic.DataDir, "data")
	}
}

func TestAddSegmentUsesNextOffset(t *testing.T) {
	topic := NewTopic("A", "data")
	topic.NextOffset = 1000
	topic.addSegment()

	if len(topic.Segments) != 2 {
		t.Fatalf("addSegment 后 Segments 长度 = %d, want 2", len(topic.Segments))
	}
	seg := topic.Segments[1]
	if seg.BaseOffset != 1000 {
		t.Errorf("新段 BaseOffset = %d, want 1000", seg.BaseOffset)
	}
	wantPath := segmentPath("data", "A", 1000)
	if seg.Path != wantPath {
		t.Errorf("新段 Path = %q, want %q", seg.Path, wantPath)
	}
	if topic.CurrentSegment() != seg {
		t.Errorf("CurrentSegment() = %+v, want %+v", topic.CurrentSegment(), seg)
	}
}

func TestPublishRollsToNewSegmentBySize(t *testing.T) {
	dir := t.TempDir()
	b := NewBroker(dir, time.Second, 100)
	b.SegmentMaxBytes = 1 // 每条消息写完后，下一次发布都会触发滚段

	for _, body := range []string{"m0", "m1", "m2"} {
		if _, err := b.Publish("A", body); err != nil {
			t.Fatalf("Publish(%q) 失败: %v", body, err)
		}
	}

	topic, ok := b.Topics["A"]
	if !ok {
		t.Fatal("找不到 topic A")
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
		if _, err := os.Stat(wantPath); err != nil {
			t.Errorf("期望段文件 %q 存在，实际: %v", wantPath, err)
		}
	}
	if topic.NextOffset != 3 {
		t.Errorf("NextOffset = %d, want 3", topic.NextOffset)
	}
	if len(topic.Messages) != 3 {
		t.Errorf("Messages 长度 = %d, want 3", len(topic.Messages))
	}
}

func TestPublishNoRolloverUnderSizeLimit(t *testing.T) {
	dir := t.TempDir()
	b := NewBroker(dir, time.Second, 100)

	for i := 0; i < 5; i++ {
		if _, err := b.Publish("A", "msg"); err != nil {
			t.Fatalf("Publish 第 %d 条失败: %v", i, err)
		}
	}

	topic := b.Topics["A"]
	if len(topic.Segments) != 1 {
		t.Fatalf("Segments 长度 = %d, want 1（默认 1MB 阈值下不应滚段）", len(topic.Segments))
	}
	if topic.NextOffset != 5 {
		t.Errorf("NextOffset = %d, want 5", topic.NextOffset)
	}
}

func TestPublishSkipsRolloverWhenSegmentMaxBytesNonPositive(t *testing.T) {
	cases := []struct {
		name     string
		maxBytes int64
	}{
		{"zero", 0},
		{"negative", -1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			b := NewBroker(dir, time.Second, 100)
			b.SegmentMaxBytes = tc.maxBytes

			for i := 0; i < 3; i++ {
				if _, err := b.Publish("A", "msg"); err != nil {
					t.Fatalf("SegmentMaxBytes=%d 时 Publish 失败: %v", tc.maxBytes, err)
				}
			}

			topic := b.Topics["A"]
			if len(topic.Segments) != 1 {
				t.Errorf("SegmentMaxBytes=%d 时 Segments 长度 = %d, want 1", tc.maxBytes, len(topic.Segments))
			}
			if topic.NextOffset != 3 {
				t.Errorf("NextOffset = %d, want 3", topic.NextOffset)
			}
		})
	}
}
