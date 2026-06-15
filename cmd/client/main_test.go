package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

// TestRunClientUsesRealTCP 验证客户端能够发送终端输入，并接收服务器响应。
// 这是一个小型集成测试：它不启动完整 IM Server，但使用了真实本地 TCP 连接。
func TestRunClientUsesRealTCP(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	received := make(chan []string, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			received <- []string{"accept error: " + acceptErr.Error()}
			return
		}
		defer conn.Close()

		var lines []string
		scanner := bufio.NewScanner(conn)
		for scanner.Scan() {
			line := scanner.Text()
			lines = append(lines, line)
			fmt.Fprintln(conn, "server received: "+line)
		}
		received <- lines
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	input := strings.NewReader("rename|alice\nwho\n")
	var output bytes.Buffer
	if err := runClient(ctx, listener.Addr().String(), input, &output); err != nil {
		t.Fatalf("runClient: %v", err)
	}

	gotLines := <-received
	wantLines := []string{"rename|alice", "who"}
	if strings.Join(gotLines, "|") != strings.Join(wantLines, "|") {
		t.Fatalf("server received %v, want %v", gotLines, wantLines)
	}

	for _, want := range []string{
		"server received: rename|alice",
		"server received: who",
		"服务器已断开连接",
	} {
		if !strings.Contains(output.String(), want) {
			t.Fatalf("client output missing %q:\n%s", want, output.String())
		}
	}
}
