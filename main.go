package main

import "log"

func main() {
	server := NewServer("127.0.0.1", 8888)

	// Start 会一直运行并接收客户端连接。
	// 如果启动失败，由程序入口统一记录错误并退出。
	if err := server.Start(); err != nil {
		log.Fatal(err)
	}
}
