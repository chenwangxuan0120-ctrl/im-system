package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"time"
)

const (
	dialTimeout   = 5 * time.Second
	maxLineLength = 64 * 1024
)

// lineEvent 表示从键盘或服务器读取到的一行数据，或者该读取流已经结束。
type lineEvent struct {
	line string
	err  error
	done bool
}

func main() {
	address := flag.String("addr", "127.0.0.1:8888", "IM 服务器地址")
	flag.Parse()

	// Ctrl+C 会取消 context，让客户端主动退出并关闭 TCP 连接。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if err := runClient(ctx, *address, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "客户端错误：", err)
		os.Exit(1)
	}
}

// runClient 负责建立连接，并协调“终端输入”和“服务器消息”两个并发读取流程。
// input/output 使用 io.Reader/io.Writer，而不是直接写死 os.Stdin/os.Stdout，便于自动化测试。
func runClient(ctx context.Context, address string, input io.Reader, output io.Writer) error {
	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return fmt.Errorf("连接 %s 失败: %w", address, err)
	}
	defer conn.Close()

	fmt.Fprintf(output, "已连接到 %s\n", address)
	fmt.Fprintln(output, "命令：who | rename|新名字 | to|用户名|消息内容")

	inputEvents := make(chan lineEvent)
	serverEvents := make(chan lineEvent)

	// 键盘输入可能长时间阻塞，所以放进独立 goroutine。
	go scanLines(input, inputEvents)
	// 接收服务器消息也会阻塞，同样使用独立 goroutine。
	go scanLines(conn, serverEvents)

	for {
		select {
		case <-ctx.Done():
			fmt.Fprintln(output, "客户端已退出")
			return nil

		case event := <-inputEvents:
			if event.err != nil {
				return fmt.Errorf("读取终端输入失败: %w", event.err)
			}
			if event.done {
				// 终端输入结束后不再监听这个 channel，避免 select 反复选中它。
				inputEvents = nil
				// 只关闭 TCP 的发送方向；接收方向继续等待服务器最后的响应和断开通知。
				if tcpConn, ok := conn.(*net.TCPConn); ok {
					if err := tcpConn.CloseWrite(); err != nil && !errors.Is(err, net.ErrClosed) {
						return fmt.Errorf("关闭客户端发送方向失败: %w", err)
					}
				}
				continue
			}

			// Fprintln 自动补换行，与服务端 Scanner 的“一行一条消息”协议一致。
			if _, err := fmt.Fprintln(conn, event.line); err != nil {
				return fmt.Errorf("发送消息失败: %w", err)
			}

		case event := <-serverEvents:
			if event.err != nil {
				// 主动取消时连接会被关闭，此时不再把关闭错误显示给用户。
				if ctx.Err() != nil || errors.Is(event.err, net.ErrClosed) {
					return nil
				}
				return fmt.Errorf("接收服务器消息失败: %w", event.err)
			}
			if event.done {
				fmt.Fprintln(output, "服务器已断开连接")
				return nil
			}

			fmt.Fprintln(output, event.line)
		}
	}
}

// scanLines 持续按行读取数据，并把结果交回 runClient 的 select 主循环。
func scanLines(reader io.Reader, events chan<- lineEvent) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 4096), maxLineLength)

	for scanner.Scan() {
		events <- lineEvent{line: scanner.Text()}
	}

	events <- lineEvent{err: scanner.Err(), done: true}
}
