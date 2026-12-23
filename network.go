package main

import (
	"bufio"
	"encoding/json"
	"io"
	"log"
	"net"
	"strings"
)

func (b *Broker) Start(addr string) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()

	for {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		go b.handleConn(conn)
	}
}

func (b *Broker) handleConn(conn net.Conn) {
	defer conn.Close()
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if err != io.EOF {
				log.Printf("read error: %v", err)
			}
			return
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		var req Request
		err = json.Unmarshal([]byte(line), &req)
		if err != nil {
			json.NewEncoder(conn).Encode(errorResponse("invalid json: " + err.Error()))
			continue
		}

		var resp Response
		switch req.Cmd {
		case CmdPublish:
			resp = b.handlePublish(req)
		case CmdConsume:
			resp = b.handleConsume(req)
		case CmdAck:
			resp = b.handleAck(req)
		default:
			resp = errorResponse("unknown cmd")
		}
		json.NewEncoder(conn).Encode(resp)
	}
}

func (b *Broker) handlePublish(req Request) Response {
	msg, err := b.Publish(req.Topic, req.Body)
	if err != nil {
		return Response{Status: StatusError, Error: err.Error()}
	}
	return Response{Status: StatusOK, Offset: msg.ID}
}

func (b *Broker) handleConsume(req Request) Response {
	group := groupOrDefault(req)
	msgs, next, err := b.Consume(req.Topic, group)
	if err != nil {
		return Response{Status: StatusError, Error: err.Error()}
	}
	return Response{Status: StatusOK, Messages: msgs, NextOffset: next}
}

func (b *Broker) handleAck(req Request) Response {
	group := groupOrDefault(req)

	if len(req.Offsets) > 0 {
		if err := b.BatchAck(req.Topic, group, req.Offsets); err != nil {
			return Response{Status: StatusError, Error: err.Error()}
		}
		return Response{Status: StatusOK}
	}

	if err := b.Ack(req.Topic, group, req.Offset); err != nil {
		return Response{Status: StatusError, Error: err.Error()}
	}
	return Response{Status: StatusOK}
}

func errorResponse(msg string) Response {
	return Response{Status: StatusError, Error: msg}
}
