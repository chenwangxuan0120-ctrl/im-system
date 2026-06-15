package main

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const defaultIdleTimeout = 5 * time.Minute

// Server 保存 TCP 服务器的配置和全局状态。
type Server struct {
	IP          string
	Port        int
	IdleTimeout time.Duration

	// onlineUsers 是服务端内存中的在线用户表：用户名 -> User。
	onlineUsers map[string]*User
	// 多个连接 goroutine 可能同时上下线，必须用锁保护 map。
	onlineMu sync.RWMutex

	// messageCh 是 Server 的全局广播队列。
	// 上线消息先进入这里，再由 broadcastLoop 分发给每个 User。
	messageCh chan string
}

// NewServer 创建并返回一个 Server。
// Go 没有专门的构造函数语法，通常使用 NewXxx 函数创建对象。
func NewServer(ip string, port int) *Server {
	return &Server{
		IP:          ip,
		Port:        port,
		IdleTimeout: defaultIdleTimeout,
		onlineUsers: make(map[string]*User),
		messageCh:   make(chan string, 64),
	}
}

// address 把 IP 和端口组合成 net.Listen 需要的地址。
// JoinHostPort 比手动拼接字符串更稳妥，同时正确支持 IPv6。
func (s *Server) address() string {
	return net.JoinHostPort(s.IP, strconv.Itoa(s.Port))
}

// addUser 把用户加入在线用户表。
func (s *Server) addUser(user *User) {
	s.onlineMu.Lock()
	defer s.onlineMu.Unlock()

	s.onlineUsers[user.currentName()] = user
}

// removeUser 把已断开的用户从在线用户表移除。
func (s *Server) removeUser(user *User) {
	s.onlineMu.Lock()
	defer s.onlineMu.Unlock()

	delete(s.onlineUsers, user.currentName())
}

// renameUser 在同一个写锁临界区内完成重名检查和 map 键更新。
// 这样两个用户即使同时申请相同名字，也只会有一个成功。
func (s *Server) renameUser(user *User, newName string) (string, error) {
	newName = strings.TrimSpace(newName)
	if newName == "" {
		return "", fmt.Errorf("用户名不能为空")
	}
	if len([]rune(newName)) > 20 {
		return "", fmt.Errorf("用户名不能超过 20 个字符")
	}
	if strings.ContainsAny(newName, "|\r\n\t") {
		return "", fmt.Errorf("用户名不能包含竖线或控制字符")
	}

	s.onlineMu.Lock()
	defer s.onlineMu.Unlock()

	oldName := user.currentName()
	if newName == oldName {
		return "", fmt.Errorf("新用户名与当前用户名相同")
	}
	if _, exists := s.onlineUsers[newName]; exists {
		return "", fmt.Errorf("用户名 %q 已被使用", newName)
	}

	// 在线表使用用户名作为 key，因此改名不能只修改 User.name。
	delete(s.onlineUsers, oldName)
	user.setName(newName)
	s.onlineUsers[newName] = user
	return oldName, nil
}

// onlineUserNames 返回当前在线用户名的有序快照。
// 只在复制 map 数据时持有读锁，排序和后续发送都在锁外完成。
func (s *Server) onlineUserNames() []string {
	s.onlineMu.RLock()
	names := make([]string, 0, len(s.onlineUsers))
	for name := range s.onlineUsers {
		names = append(names, name)
	}
	s.onlineMu.RUnlock()

	// Go 遍历 map 的顺序不固定，排序后客户端每次看到的结果更稳定。
	sort.Strings(names)
	return names
}

// findUser 按用户名查找在线用户。
// 这里只在访问 onlineUsers 时持有读锁，找到后立即释放，避免发送消息期间占锁。
func (s *Server) findUser(name string) (*User, bool) {
	s.onlineMu.RLock()
	defer s.onlineMu.RUnlock()

	user, exists := s.onlineUsers[name]
	return user, exists
}

// broadcast 只负责把消息投递到 Server 的全局广播队列。
// 它不直接遍历用户，真正的分发由 broadcastLoop 完成。
func (s *Server) broadcast(message string) {
	s.messageCh <- message
}

// broadcastLoop 是 Server 的广播 goroutine。
// 它从全局队列取出消息，再投递给每个在线用户的专属队列。
func (s *Server) broadcastLoop() {
	for message := range s.messageCh {
		// 先在读锁保护下快照当前在线用户。
		// 然后释放锁再发消息，避免网络慢时长时间占用 map 的锁。
		s.onlineMu.RLock()
		users := make([]*User, 0, len(s.onlineUsers))
		for _, user := range s.onlineUsers {
			users = append(users, user)
		}
		s.onlineMu.RUnlock()

		for _, user := range users {
			if !user.send(message) { //消息进入每个用户自己的 messageCh
				log.Printf("用户 %s 已离线或消息队列已满，本条广播未投递", user.currentName())
			}
		}
	}
}

// readLoop 持续读取某个客户端发来的聊天消息。
// 当前协议很简单：客户端每发送一行，就视为一条完整消息。
func (s *Server) readLoop(user *User) {
	// Scanner 会从 TCP 字节流中按换行符分割消息。
	// 即使一条消息被多次读取，或多条消息一次到达，Scanner 也会尽量按行返回。
	scanner := bufio.NewScanner(user.conn)
	// 允许单条消息最大 64 KiB，避免客户端无限制发送超大单行文本。
	scanner.Buffer(make([]byte, 4096), 64*1024)

	for scanner.Scan() {
		// 只要从客户端成功读到一行，就通知连接监控器重置空闲计时器。
		// activityCh 是缓冲 channel，通知不会阻塞当前读取循环。
		user.markActive()

		// Scanner.Text() 已经去掉行末的换行符。
		message := strings.TrimSpace(scanner.Text())
		if message == "" {
			continue
		}

		// readLoop 只负责读取和切分消息；
		// 具体业务交给 User.DoMessage，广播分发仍由 Server 统一完成。
		user.DoMessage(message)
	}

	// 客户端正常断开时 Scanner.Err() 通常为 nil；
	// 只有真正的读取错误才记录日志。
	if err := scanner.Err(); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Printf("读取用户 %s 消息失败：%v", user.currentName(), err)
	}
}

// resetTimer 从现在开始重新计算空闲时间。
// Go 1.23+ 保证 Reset 后不会收到旧计时周期残留的超时信号，直接重置即可。
func resetTimer(timer *time.Timer, timeout time.Duration) {
	timer.Reset(timeout)
}

// monitorConnection 等待“客户端断开”“用户再次活跃”或“空闲超时”。
// 返回后，handleConnection 会统一执行 Offline 和 conn.Close。
func (s *Server) monitorConnection(user *User, readDone <-chan struct{}) {
	// 非正数表示关闭空闲超时，主要方便测试或特殊运行场景。
	if s.IdleTimeout <= 0 {
		<-readDone
		return
	}

	timer := time.NewTimer(s.IdleTimeout)
	defer timer.Stop()

	for {
		select {
		case <-readDone:
			// 客户端主动断开，readLoop 已经结束。
			return
		case <-user.activityCh:
			// 收到新消息，重新从完整的 IdleTimeout 开始计时。
			resetTimer(timer, s.IdleTimeout)
		case <-timer.C:
			log.Printf("用户 %s 超过 %s 无操作，关闭连接", user.currentName(), s.IdleTimeout)
			// 关闭连接会解除 scanner.Scan() 的阻塞，使 readLoop 能够退出。
			if err := user.conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				log.Printf("关闭超时用户 %s 的连接失败：%v", user.currentName(), err)
			}
			<-readDone
			return
		}
	}
}

// handleConnection 处理一个客户端连接。
// 后续的用户上线、收发消息等业务都会从这里进入。
func (s *Server) handleConnection(conn net.Conn) {
	// 无论函数正常结束还是中途 return，都要释放网络连接。
	defer conn.Close()

	// 把底层 TCP 连接包装成更容易管理的 User。
	user := NewUser(conn, s)
	// 服务端为每个客户端启动一个独立的写 goroutine。
	// 这个 goroutine 运行在服务端，不是运行在客户端。
	go user.writeLoop()

	// 上线相关业务封装在 User.Online 中，handleConnection 只负责组织流程。
	user.Online()
	log.Printf("客户端已连接：%s", user.Addr)

	// handleConnection 结束前完成下线清理。
	defer func() {
		user.Offline()
		log.Printf("客户端已断开：%s", user.Addr)
	}()

	// readLoop 需要单独运行，handleConnection 才能同时监听空闲超时。
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		s.readLoop(user)
	}()

	// 客户端断开或空闲超时后返回，随后执行上面的 defer 完成下线清理。
	s.monitorConnection(user, readDone)
}

// Start 启动 TCP 服务器，并持续接收客户端连接。
func (s *Server) Start() error {
	address := s.address()

	// Listen 完成 socket 创建、绑定地址和端口、开始监听。
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("监听 %s 失败: %w", address, err)
	}
	// Start 结束时释放监听端口。
	defer listener.Close()

	log.Printf("TCP 服务器已启动，监听地址：%s", address)

	// 启动唯一的 Server 广播 goroutine，专门处理全局广播队列。
	go s.broadcastLoop()

	for {
		// Accept 会阻塞等待，直到有客户端连接。
		// 每次成功都会返回一个代表该客户端的 net.Conn。
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("接收客户端连接失败：%v", err)
			continue
		}

		// 每个客户端使用独立 goroutine，避免一个客户端阻塞其他连接。
		go s.handleConnection(conn)
	}
}
