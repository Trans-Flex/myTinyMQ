package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type GroupMeta struct {
	Offset   int64   `json:"offset"`
	AckedSet []int64 `json:"acked_set"`
}

type MetaData struct {
	Groups map[string]GroupMeta `json:"groups"`
}

func (b *Broker) loadFromDisk() error {
	err := os.MkdirAll(b.DataDir, 0755)
	if err != nil {
		return err
	}

	entries, err := os.ReadDir(b.DataDir)
	if err != nil {
		return err
	}

	segmentsByTopic := make(map[string][]Segment)
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		topic, baseOffset, ok := parseSegmentFileName(name)
		if !ok {
			continue
		}
		//分组并排序
		segmentsByTopic[topic] = append(segmentsByTopic[topic], Segment{
			BaseOffset: baseOffset,
			Path:       filepath.Join(b.DataDir, e.Name()),
		})
	}

	for topic, segments := range segmentsByTopic {
		sort.Slice(segments, func(i, j int) bool {
			return segments[i].BaseOffset < segments[j].BaseOffset
		})

		t, err := b.loadTopic(topic, segments)
		if err != nil {
			log.Printf("加载 topic %s 失败: %v", topic, err)
			continue
		}
		b.Topics[topic] = t
	}
	return nil
}

func readSegmentMessages(path string) ([]Message, error) {
	f, err := os.Open(path)
	if err != nil {
		return []Message{}, fmt.Errorf("打开 %s 失败: %v", path, err)
	}
	defer f.Close()

	var msgs []Message
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		var msg Message
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			log.Printf("跳过损坏的行: %v", err)
			continue
		}
		msgs = append(msgs, msg)
	}
	if err := scanner.Err(); err != nil {
		return []Message{}, fmt.Errorf("读取 %s 失败: %v", path, err)
	}

	return msgs, nil
}

func loadGroupStates(metaPath string) map[string]*GroupState {
	if data, err := os.ReadFile(metaPath); err == nil {
		var metaData MetaData
		if err := json.Unmarshal(data, &metaData); err == nil {
			gStateMap := make(map[string]*GroupState)
			for name, gMeta := range metaData.Groups {
				gState := &GroupState{
					AckedOffset: gMeta.Offset,
					Pending:     make(map[int64]time.Time),
					AckedSet:    make(map[int64]bool),
				}

				for _, offset := range gMeta.AckedSet {
					gState.AckedSet[offset] = true
				}
				gStateMap[name] = gState
			}
			return gStateMap
		}
	}
	return map[string]*GroupState{}
}

func (b *Broker) loadTopic(topic string, segments []Segment) (*Topic, error) {
	t := NewTopic(topic, b.DataDir)
	t.Segments = segments
	var nextOffset int64
	for _, segment := range segments {
		msgs, err := readSegmentMessages(segment.Path)
		if err != nil {
			return nil, err
		}
		t.Messages = append(t.Messages, msgs...)
		nextOffset = segment.BaseOffset + int64(len(msgs))
	}
	t.NextOffset = nextOffset

	gStateMap := loadGroupStates(t.MetaPath)
	if len(gStateMap) == 0 {
		t.GroupStates["default"] = t.newGroup()
	} else {
		t.GroupStates = gStateMap
	}

	return t, nil
}
