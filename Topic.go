package main

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type GroupState struct {
	AckedOffset int64
	Pending     map[int64]time.Time
	AckedSet    map[int64]bool
}

type Topic struct {
	Name        string
	Messages    []Message
	NextOffset  int64
	GroupStates map[string]*GroupState
	Mu          sync.Mutex
	Segments    []Segment
	MetaPath    string
	DataDir     string
}

type Segment struct {
	BaseOffset int64
	Path       string
}

func NewTopic(name, dataDir string) *Topic {
	topic := &Topic{
		Name:        name,
		NextOffset:  0,
		Segments:    []Segment{},
		MetaPath:    filepath.Join(dataDir, name+".meta"),
		DataDir:     dataDir,
		GroupStates: make(map[string]*GroupState),
	}
	topic.addSegment()
	return topic
}

func (t *Topic) addSegment() {
	base := t.NextOffset
	t.Segments = append(t.Segments, Segment{
		BaseOffset: base,
		Path:       segmentPath(t.DataDir, t.Name, base),
	})
}

func (t *Topic) CurrentSegment() Segment {
	return t.Segments[len(t.Segments)-1]
}

func (t *Topic) FirstOffset() int64 {
	return t.Segments[0].BaseOffset
}

func (t *Topic) newGroup() *GroupState {
	return &GroupState{
		AckedOffset: t.FirstOffset(),
		Pending:     make(map[int64]time.Time),
		AckedSet:    make(map[int64]bool),
	}
}

func segmentPath(dataDir, topic string, baseOffset int64) string {
	name := fmt.Sprintf("%s-%010d.log", topic, baseOffset)
	return filepath.Join(dataDir, name)
}

func parseSegmentFileName(name string) (topic string, baseOffset int64, ok bool) {
	if !strings.HasSuffix(name, ".log") {
		return "", 0, false
	}

	cur := name[:len(name)-4]
	idx := strings.LastIndex(cur, "-")
	if idx == -1 { //旧格式
		return cur, 0, true
	}

	baseStr := cur[idx+1:]
	base, err := strconv.ParseInt(baseStr, 10, 64)
	if err != nil {
		return "", 0, false
	}
	topic = cur[:idx]
	return topic, base, true
}
