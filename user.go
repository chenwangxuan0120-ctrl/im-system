package main

import (
	"log"
	"net"
	"strings"
	"sync"
)

// User 是服务端内部的用户对象，用来代表一个已连接的客户端。
// 它本身不在客户端运行，而是保存服务端管理该客户端所需的状态。
type User struct {
	Addr string

	// 改名时，广播协程可能同时读取用户名，因此用户名也需要并发保护。
	nameMu sync.RWMutex
	name   string

	// server 指向管理当前用户的服务器。
	// User 通过它申请上线、下线和广播，但在线表与广播队列仍由 Server 统一管理。
	server *Server

	// messageCh 位于服务端内存中，是该用户专属的“待发送消息队列”。
	// 广播协程会把消息放进来，该用户的 writeLoop 再把消息写入 TCP 连接。
	// channel 不会跨越网络，客户端不能直接访问它。
	messageCh chan string

	// done 是服务端内部的停止信号。
	// 它关闭时，说明客户端已离线，writeLoop 应当退出。
	done chan struct{}

	// activityCh 是用户活动信号：readLoop 每读到一行就尝试通知一次。
	// 容量为 1 可以合并短时间内的连续通知，避免读取 goroutine 被阻塞。
	activityCh chan struct{}

	// conn 是服务端持有的 TCP 连接，它的另一端是该客户端。
	// 只有通过 conn.Read/conn.Write，数据才会真正跨过网络。
	conn net.Conn
}

// NewUser 在服务端中把一条 TCP 连接包装成 User。
func NewUser(conn net.Conn, server *Server) *User {
	address := conn.RemoteAddr().String()

	return &User{
		// 用户刚连接时还没有自定义名字，先用客户端地址作为初始用户名。
		name: address,
		Addr: address,

		// 缓冲大小 16 表示最多可以暂存 16 条尚未被 writeLoop 取走的消息。
		messageCh:  make(chan string, 16),
		done:       make(chan struct{}),
		activityCh: make(chan struct{}, 1),
		conn:       conn,
		server:     server,
	}
}

// markActive 非阻塞地报告一次用户活动。
// 如果已有一个信号尚未处理，本次信号可以合并，因为监控器只关心“最近活跃过”。
func (u *User) markActive() {
	select {
	case u.activityCh <- struct{}{}:
	default:
	}
}

// currentName 安全读取当前用户名。
func (u *User) currentName() string {
	u.nameMu.RLock()
	defer u.nameMu.RUnlock()
	return u.name
}

// setName 只负责安全修改 User 内部的用户名。
// 调用者还必须同步更新 Server.onlineUsers 的 map 键。
func (u *User) setName(name string) {
	u.nameMu.Lock()
	defer u.nameMu.Unlock()
	u.name = name
}

// Online 封装用户上线业务。
// User 发起业务动作，真正的在线表写入和广播分发仍由 Server 完成。
func (u *User) Online() {
	u.server.addUser(u)
	u.server.broadcast("用户 " + u.currentName() + " 已上线")
}

// Offline 封装用户下线业务：先从在线表移除，再停止写协程并广播下线消息。
func (u *User) Offline() {
	name := u.currentName()
	u.server.removeUser(u)
	u.stop()
	u.server.broadcast("用户 " + name + " 已下线")
}

// DoMessage 是用户消息的业务入口。
// 命令在这里分流；普通文本仍然进入 Server 的全局广播队列。
func (u *User) DoMessage(message string) {
	if message == "who" {
		u.sendOnlineUsers()
		return
	}
	if strings.HasPrefix(message, "rename|") {
		u.rename(strings.TrimSpace(strings.TrimPrefix(message, "rename|")))
		return
	}
	if strings.HasPrefix(message, "to|") {
		u.privateMessage(message)
		return
	}

	u.server.broadcast(u.currentName() + ": " + message)
}

// privateMessage 解析并执行私聊命令：to|目标用户名|消息内容。
// 私聊直接进入目标用户的专属 messageCh，不经过 Server.messageCh。
func (u *User) privateMessage(command string) {
	// SplitN(..., 3) 最多切成三段，因此消息正文中即使包含竖线也会被保留。
	parts := strings.SplitN(command, "|", 3)
	if len(parts) != 3 {
		u.send("私聊格式错误，请使用：to|用户名|消息内容")
		return
	}

	targetName := strings.TrimSpace(parts[1])
	content := strings.TrimSpace(parts[2])
	if targetName == "" || content == "" {
		u.send("私聊格式错误，用户名和消息内容不能为空")
		return
	}

	target, exists := u.server.findUser(targetName)
	if !exists {
		u.send("私聊失败：用户 " + targetName + " 不在线")
		return
	}

	senderName := u.currentName()
	if !target.send("[私聊] " + senderName + ": " + content) {
		u.send("私聊失败：用户 " + targetName + " 当前无法接收消息")
		return
	}

	// 发送者也收到确认，便于判断私聊是否已经进入目标用户的发送队列。
	if target != u {
		u.send("[私聊给 " + targetName + "] " + content)
	}
}

// rename 请求 Server 原子地更新在线表和用户名。
// 改名失败只通知当前用户；成功后向所有在线用户广播变化。
func (u *User) rename(newName string) {
	oldName, err := u.server.renameUser(u, newName)
	if err != nil {
		if !u.send("改名失败：" + err.Error()) {
			log.Printf("向用户 %s 返回改名错误失败", u.currentName())
		}
		return
	}

	u.server.broadcast("用户 " + oldName + " 已改名为 " + newName)
}

// sendOnlineUsers 只把在线列表发给发起查询的当前用户，不经过全局广播。
func (u *User) sendOnlineUsers() {
	names := u.server.onlineUserNames()
	lines := make([]string, 0, len(names)+1)
	lines = append(lines, "当前在线用户：")
	for _, name := range names {
		lines = append(lines, "- "+name)
	}

	if !u.send(strings.Join(lines, "\n")) {
		log.Printf("向用户 %s 返回在线列表失败：用户已离线或消息队列已满", u.currentName())
	}
}

// send 在服务端内部把消息放入该用户的待发送队列。
// 这一步还没有经过网络；真正的网络发送由 writeLoop 调用 conn.Write 完成。
func (u *User) send(message string) bool {
	select {
	case <-u.done:
		return false
	case u.messageCh <- message:
		return true
	default:
		// 队列已满时不阻塞整个广播协程。
		return false
	}
}

// stop 通知该用户的 writeLoop 退出。
// 当前只由 handleConnection 在用户下线时调用一次。
func (u *User) stop() {
	close(u.done)
}

// writeLoop 是运行在服务端的用户写协程。
// 它持续等待 messageCh 中的消息，然后通过 conn 发送给真正的客户端。
func (u *User) writeLoop() {
	for {
		select {
		case <-u.done:
			return
		case message := <-u.messageCh:
			// TCP 发送的是字节，因此要把 string 转换为 []byte。
			if _, err := u.conn.Write([]byte(message + "\n")); err != nil {
				log.Printf("向用户 %s 发送消息失败：%v", u.currentName(), err)
				return
			}
		}
	}
}
