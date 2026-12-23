package main

import (
	"encoding/json"
	"net"
	"os"
	"testing"
	"time"
)

func TestNetworkPublishConsume(t *testing.T) {
	b := newTestBroker()

	// 1. 起临时 listener
	listener, err := net.Listen("tcp", "127.0.0.1:19092")
	if err != nil {
		t.Fatalf("listen 失败: %v", err)
	}
	defer listener.Close()

	// 2. 后台 accept
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go b.handleConn(conn)
		}
	}()

	// 3. 客户端连上
	conn, err := net.Dial("tcp", "127.0.0.1:19092")
	if err != nil {
		t.Fatalf("dial 失败: %v", err)
	}
	defer conn.Close()

	encoder := json.NewEncoder(conn)
	decoder := json.NewDecoder(conn)

	// 4. publish
	encoder.Encode(Request{Cmd: CmdPublish, Topic: "A", Body: "hello"})
	var resp Response
	decoder.Decode(&resp)
	if resp.Status != StatusOK {
		t.Fatalf("publish 失败: %+v", resp)
	}
	if resp.Offset != 0 {
		t.Errorf("期望 offset = 0，实际 %d", resp.Offset)
	}

	// 5. consume
	encoder.Encode(Request{Cmd: CmdConsume, Topic: "A", Offset: 0})
	decoder.Decode(&resp)
	if len(resp.Messages) != 1 {
		t.Fatalf("期望 1 条消息，实际 %d 条", len(resp.Messages))
	}
	if resp.Messages[0].Body != "hello" {
		t.Errorf("期望 body = hello，实际 %s", resp.Messages[0].Body)
	}
}

func TestNetworkConsumerWithAck(t *testing.T) {
	os.RemoveAll("data_test")
	os.MkdirAll("data_test", 0755)

	b := newTestBroker()

	listener, err := net.Listen("tcp", "127.0.0.1:19092")
	if err != nil {
		t.Fatalf("listen 失败: %v", err)
	}
	defer listener.Close()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go b.handleConn(conn)
		}
	}()

	// 发 3 条
	conn1, err := net.Dial("tcp", "127.0.0.1:19092")
	if err != nil {
		t.Fatalf("dial 失败: %v", err)
	}
	defer conn1.Close()

	enc1 := json.NewEncoder(conn1)
	dec1 := json.NewDecoder(conn1)

	for i := 0; i < 3; i++ {
		enc1.Encode(Request{Cmd: CmdPublish, Topic: "workflow", Body: "task"})
		var resp Response
		dec1.Decode(&resp)
		if resp.Status != StatusOK {
			t.Fatalf("publish 失败: %+v", resp)
		}
	}

	// 消费者 1：拉全部，ACK 前两条，然后崩溃（断开连接）
	conn2, err := net.Dial("tcp", "127.0.0.1:19092")
	if err != nil {
		t.Fatalf("consumer dial 失败: %v", err)
	}
	enc2 := json.NewEncoder(conn2)
	dec2 := json.NewDecoder(conn2)

	enc2.Encode(Request{Cmd: CmdConsume, Topic: "workflow"})
	var resp Response
	dec2.Decode(&resp)

	if len(resp.Messages) != 3 {
		t.Fatalf("期望 3 条消息，实际 %d 条", len(resp.Messages))
	}

	for i := 0; i < 2; i++ {
		enc2.Encode(Request{Cmd: CmdAck, Topic: "workflow", Offset: int64(i)})
		var ackResp Response
		dec2.Decode(&ackResp)
		if ackResp.Status != StatusOK {
			t.Fatalf("ACK %d 失败: %+v", i, ackResp)
		}
	}

	// 模拟崩溃：直接关闭连接（第 3 条没 ACK，仍在 Pending 里）
	conn2.Close()

	// 等超时（newTestBroker 里 timeout 是 200ms）
	time.Sleep(300 * time.Millisecond)

	// 新消费者重启：应该只拿到第 3 条（ID=2）
	conn3, err := net.Dial("tcp", "127.0.0.1:19092")
	if err != nil {
		t.Fatalf("new consumer dial 失败: %v", err)
	}
	defer conn3.Close()

	enc3 := json.NewEncoder(conn3)
	dec3 := json.NewDecoder(conn3)

	enc3.Encode(Request{Cmd: CmdConsume, Topic: "workflow"})
	var resp3 Response
	dec3.Decode(&resp3)

	if len(resp3.Messages) != 1 {
		t.Fatalf("重启消费者后期望 1 条未确认消息，实际 %d 条", len(resp3.Messages))
	}
	if resp3.Messages[0].ID != 2 {
		t.Errorf("期望拿到第 3 条消息(ID=2)，实际 ID=%d", resp3.Messages[0].ID)
	}
}
