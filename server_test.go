package main

import (
	"net"
	"reflect"
	"testing"
	"time"
)

func newTestUser(name string, server *Server) *User {
	return &User{
		Addr:       name,
		name:       name,
		server:     server,
		messageCh:  make(chan string, 4),
		done:       make(chan struct{}),
		activityCh: make(chan struct{}, 1),
	}
}

func TestIdleConnectionTimesOut(t *testing.T) {
	server := NewServer("127.0.0.1", 8888)
	server.IdleTimeout = 50 * time.Millisecond
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	done := make(chan struct{})
	go func() {
		server.handleConnection(serverConn)
		close(done)
	}()

	select {
	case <-done:
		if names := server.onlineUserNames(); len(names) != 0 {
			t.Fatalf("timed-out user still online: %v", names)
		}
	case <-time.After(time.Second):
		t.Fatal("idle connection was not closed after timeout")
	}
}

func TestUserActivityResetsIdleTimeout(t *testing.T) {
	server := NewServer("127.0.0.1", 8888)
	server.IdleTimeout = 300 * time.Millisecond
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	done := make(chan struct{})
	go func() {
		server.handleConnection(serverConn)
		close(done)
	}()

	// 在第一次超时之前发送消息，readLoop 应当报告活动并重置计时器。
	time.Sleep(100 * time.Millisecond)
	if _, err := clientConn.Write([]byte("hello\n")); err != nil {
		t.Fatalf("send activity message: %v", err)
	}

	// 此时已经越过最初的 300ms 截止点，但尚未到重置后的截止点。
	select {
	case <-done:
		t.Fatal("connection timed out even though user activity reset the timer")
	case <-time.After(220 * time.Millisecond):
	}

	// 活动之后继续空闲，最终仍应超时退出。
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("connection did not time out after the reset interval")
	}
}

func TestRenameUpdatesOnlineUserMap(t *testing.T) {
	server := NewServer("127.0.0.1", 8888)
	alice := newTestUser("alice", server)
	server.addUser(alice)

	alice.DoMessage("rename|carol")

	if got := alice.currentName(); got != "carol" {
		t.Fatalf("currentName() = %q, want %q", got, "carol")
	}
	wantNames := []string{"carol"}
	if got := server.onlineUserNames(); !reflect.DeepEqual(got, wantNames) {
		t.Fatalf("onlineUserNames() = %v, want %v", got, wantNames)
	}
	select {
	case got := <-server.messageCh:
		want := "用户 alice 已改名为 carol"
		if got != want {
			t.Fatalf("rename broadcast = %q, want %q", got, want)
		}
	default:
		t.Fatal("successful rename was not broadcast")
	}
}

func TestRenameRejectsDuplicateName(t *testing.T) {
	server := NewServer("127.0.0.1", 8888)
	alice := newTestUser("alice", server)
	bob := newTestUser("bob", server)
	server.addUser(alice)
	server.addUser(bob)

	alice.DoMessage("rename|bob")

	if got := alice.currentName(); got != "alice" {
		t.Fatalf("duplicate rename changed name to %q", got)
	}
	select {
	case got := <-alice.messageCh:
		want := `改名失败：用户名 "bob" 已被使用`
		if got != want {
			t.Fatalf("rename error = %q, want %q", got, want)
		}
	default:
		t.Fatal("requester did not receive duplicate-name error")
	}
}

func TestOnlineUserNamesSorted(t *testing.T) {
	server := NewServer("127.0.0.1", 8888)
	server.addUser(newTestUser("charlie", server))
	server.addUser(newTestUser("alice", server))
	server.addUser(newTestUser("bob", server))

	got := server.onlineUserNames()
	want := []string{"alice", "bob", "charlie"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("onlineUserNames() = %v, want %v", got, want)
	}
}

func TestWhoRepliesOnlyToRequester(t *testing.T) {
	server := NewServer("127.0.0.1", 8888)
	alice := newTestUser("alice", server)
	bob := newTestUser("bob", server)
	server.addUser(alice)
	server.addUser(bob)

	alice.DoMessage("who")

	want := "当前在线用户：\n- alice\n- bob"
	select {
	case got := <-alice.messageCh:
		if got != want {
			t.Fatalf("who response = %q, want %q", got, want)
		}
	default:
		t.Fatal("requester did not receive the online-user response")
	}

	select {
	case message := <-bob.messageCh:
		t.Fatalf("another user unexpectedly received %q", message)
	default:
	}

	select {
	case message := <-server.messageCh:
		t.Fatalf("who command was unexpectedly broadcast: %q", message)
	default:
	}
}

func TestPrivateMessageOnlyReachesTarget(t *testing.T) {
	server := NewServer("127.0.0.1", 8888)
	alice := newTestUser("alice", server)
	bob := newTestUser("bob", server)
	carol := newTestUser("carol", server)
	server.addUser(alice)
	server.addUser(bob)
	server.addUser(carol)

	alice.DoMessage("to|bob|hello|with pipe")

	select {
	case got := <-bob.messageCh:
		want := "[私聊] alice: hello|with pipe"
		if got != want {
			t.Fatalf("target message = %q, want %q", got, want)
		}
	default:
		t.Fatal("target did not receive the private message")
	}

	select {
	case got := <-alice.messageCh:
		want := "[私聊给 bob] hello|with pipe"
		if got != want {
			t.Fatalf("sender confirmation = %q, want %q", got, want)
		}
	default:
		t.Fatal("sender did not receive the private-message confirmation")
	}

	select {
	case got := <-carol.messageCh:
		t.Fatalf("unrelated user unexpectedly received %q", got)
	default:
	}

	select {
	case got := <-server.messageCh:
		t.Fatalf("private message was unexpectedly broadcast: %q", got)
	default:
	}
}

func TestPrivateMessageRejectsOfflineTarget(t *testing.T) {
	server := NewServer("127.0.0.1", 8888)
	alice := newTestUser("alice", server)
	server.addUser(alice)

	alice.DoMessage("to|bob|hello")

	select {
	case got := <-alice.messageCh:
		want := "私聊失败：用户 bob 不在线"
		if got != want {
			t.Fatalf("offline-target error = %q, want %q", got, want)
		}
	default:
		t.Fatal("sender did not receive the offline-target error")
	}
}

func TestPrivateMessageRejectsInvalidFormat(t *testing.T) {
	server := NewServer("127.0.0.1", 8888)
	alice := newTestUser("alice", server)
	server.addUser(alice)

	alice.DoMessage("to|bob")

	select {
	case got := <-alice.messageCh:
		want := "私聊格式错误，请使用：to|用户名|消息内容"
		if got != want {
			t.Fatalf("invalid-format error = %q, want %q", got, want)
		}
	default:
		t.Fatal("sender did not receive the invalid-format error")
	}
}
