# IM-System

一个用于学习 Go TCP、goroutine、channel 和并发状态管理的即时通信系统。

## 启动服务器

在项目根目录执行：

```bash
go run .
```

服务器默认监听 `127.0.0.1:8888`。

## 启动客户端

另开一个终端：

```bash
go run ./cmd/client
```

连接其他地址：

```bash
go run ./cmd/client -addr 127.0.0.1:8888
```

可以打开多个客户端终端测试多人通信。

## 客户端命令

```text
who                     查询在线用户
rename|alice            修改用户名
to|bob|hello            私聊 Bob
普通文本                 发送群聊消息
```

按 `Ctrl+C` 退出客户端。用户连续 5 分钟没有发送消息时，服务器会关闭该连接。

## 验证

```bash
go test ./...
go vet ./...
go build ./...
```
