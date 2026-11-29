//go:build unix

package main

import (
	"anytls/proxy/padding"
	"anytls/proxy/session"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

func dialTestAnyTLSSession(t *testing.T, serverAddr, password string) (*session.Session, net.Conn) {
	t.Helper()
	raw, err := net.DialTimeout("tcp", serverAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial server %s: %v", serverAddr, err)
	}
	tlsConn := tls.Client(raw, &tls.Config{InsecureSkipVerify: true})
	sum := sha256.Sum256([]byte(password))
	auth := make([]byte, 34)
	copy(auth[:32], sum[:])
	binary.BigEndian.PutUint16(auth[32:34], 0)
	if _, err := tlsConn.Write(auth); err != nil {
		_ = tlsConn.Close()
		t.Fatalf("write auth: %v", err)
	}
	pf := padding.NewDefaultPaddingFactory()
	pf.Store(padding.NewPaddingFactory([]byte("stop=0")))
	sess := session.NewClientSession(tlsConn, pf)
	sess.Run()
	return sess, tlsConn
}

func openTestStreamTo(t *testing.T, sess *session.Session, destAddr string) *session.Stream {
	t.Helper()
	dest := M.ParseSocksaddr(destAddr)
	addrBuf := buf.NewSize(M.SocksaddrSerializer.AddrPortLen(dest))
	defer addrBuf.Release()
	if err := M.SocksaddrSerializer.WriteAddrPort(addrBuf, dest); err != nil {
		t.Fatalf("encode dest %s: %v", destAddr, err)
	}
	stream, err := sess.OpenStreamWithData(addrBuf.Bytes())
	if err != nil {
		t.Fatalf("OpenStreamWithData(%s): %v", destAddr, err)
	}
	return stream
}

func TestHotReloadHandsOffListenerAndDrainsActiveStream(t *testing.T) {
	dir := t.TempDir()
	binPath := filepath.Join(dir, "anytls-server")
	build := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build cmd/server: %v\n%s", err, out)
	}

	// Reserve a free port, then release it for the server binary to bind.
	probeLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverAddr := probeLn.Addr().String()
	_ = probeLn.Close()

	// Create a mock systemd NOTIFY_SOCKET.
	notifyPath := filepath.Join(dir, "notify.sock")
	notifyConn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: notifyPath, Net: "unixgram"})
	if err != nil {
		t.Fatal(err)
	}
	defer notifyConn.Close()
	notifyCh := make(chan string, 32)
	go func() {
		var b [1024]byte
		for {
			n, err := notifyConn.Read(b[:])
			if err != nil {
				return
			}
			notifyCh <- string(b[:n])
		}
	}()

	waitNotify := func(wantSubstr string) string {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case msg := <-notifyCh:
				if strings.Contains(msg, wantSubstr) {
					return msg
				}
			case <-deadline:
				t.Fatalf("timed out waiting for sd_notify containing %q", wantSubstr)
			}
		}
	}

	// Hold-open backend for the active stream that spans the reload.
	holdLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer holdLn.Close()
	holdRelease := make(chan struct{})
	go func() {
		for {
			c, err := holdLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				req := make([]byte, 4)
				if _, err := io.ReadFull(conn, req); err != nil {
					return
				}
				_, _ = conn.Write([]byte("part1"))
				<-holdRelease
				_, _ = conn.Write([]byte("part2"))
			}(c)
		}
	}()

	// Fast echo backend for quick requests.
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echoLn.Close()
	go func() {
		for {
			c, err := echoLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()

	const password = "reload-test-password"
	cmd := exec.Command(binPath, "-l", serverAddr, "-p", password, "-fallback", "", "-drain", "15s", "-stop-drain", "2s")
	cmd.Env = append(os.Environ(), "NOTIFY_SOCKET="+notifyPath, "LOG_LEVEL=warn")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}
	oldPID := cmd.Process.Pid
	oldDone := make(chan error, 1)
	go func() { oldDone <- cmd.Wait() }()
	var newPID int
	defer func() {
		closeOnce := func() {
			select {
			case <-holdRelease:
			default:
				close(holdRelease)
			}
		}
		closeOnce()
		if newPID > 0 {
			_ = syscall.Kill(newPID, syscall.SIGKILL)
		}
		_ = syscall.Kill(oldPID, syscall.SIGKILL)
	}()

	waitNotify("READY=1")

	// 1. Open an active long-lived stream through PID 1.
	activeSess, _ := dialTestAnyTLSSession(t, serverAddr, password)
	defer activeSess.Close()
	activeStream := openTestStreamTo(t, activeSess, holdLn.Addr().String())
	if _, err := activeStream.Write([]byte("hold")); err != nil {
		t.Fatal(err)
	}
	part1 := make([]byte, 5)
	if _, err := io.ReadFull(activeStream, part1); err != nil || string(part1) != "part1" {
		t.Fatalf("part1 = %q, err = %v", part1, err)
	}

	// 2. Open an idle session to PID 1 (complete 1 stream, leave session idle).
	idleSess, _ := dialTestAnyTLSSession(t, serverAddr, password)
	defer idleSess.Close()
	idleStream := openTestStreamTo(t, idleSess, echoLn.Addr().String())
	if _, err := idleStream.Write([]byte("idle")); err != nil {
		t.Fatal(err)
	}
	echoReply := make([]byte, 4)
	if _, err := io.ReadFull(idleStream, echoReply); err != nil || string(echoReply) != "idle" {
		t.Fatalf("idle echo = %q, err = %v", echoReply, err)
	}
	_ = idleStream.Close()

	// 3. Atomically replace the binary on disk (simulating atomic_install), then send SIGUSR2.
	replacement := filepath.Join(dir, "anytls-server.new")
	binBytes, err := os.ReadFile(binPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(replacement, binBytes, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, binPath); err != nil {
		t.Fatal(err)
	}

	if err := syscall.Kill(oldPID, syscall.SIGUSR2); err != nil {
		t.Fatalf("send SIGUSR2: %v", err)
	}

	waitNotify("RELOADING=1")
	readyMsg := waitNotify("MAINPID=")
	for _, line := range strings.Split(readyMsg, "\n") {
		if raw, ok := strings.CutPrefix(line, "MAINPID="); ok {
			newPID, err = strconv.Atoi(strings.TrimSpace(raw))
			if err != nil {
				t.Fatalf("parse MAINPID from %q: %v", readyMsg, err)
			}
		}
	}
	if newPID <= 0 || newPID == oldPID {
		t.Fatalf("expected new MAINPID != %d, got %d (msg=%q)", oldPID, newPID, readyMsg)
	}

	// 4. Idle session on old PID must be closed promptly by BeginDrain.
	deadline := time.Now().Add(2 * time.Second)
	for !idleSess.IsClosed() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !idleSess.IsClosed() {
		t.Fatal("idle session on draining server was not closed")
	}

	// 5. Old PID must still be alive while the active stream is open.
	select {
	case err := <-oldDone:
		t.Fatalf("old process exited prematurely while active stream was in flight: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	// 6. New connections must succeed immediately through the successor (0 downtime).
	freshSess, _ := dialTestAnyTLSSession(t, serverAddr, password)
	defer freshSess.Close()
	freshStream := openTestStreamTo(t, freshSess, echoLn.Addr().String())
	if _, err := freshStream.Write([]byte("new!")); err != nil {
		t.Fatal(err)
	}
	freshReply := make([]byte, 4)
	if _, err := io.ReadFull(freshStream, freshReply); err != nil || string(freshReply) != "new!" {
		t.Fatalf("fresh echo = %q, err = %v", freshReply, err)
	}
	_ = freshStream.Close()
	_ = freshSess.Close()

	// 7. Release the in-flight stream on PID 1; it must finish intact and PID 1 must exit 0.
	close(holdRelease)
	part2 := make([]byte, 5)
	if _, err := io.ReadFull(activeStream, part2); err != nil || string(part2) != "part2" {
		t.Fatalf("part2 after reload = %q, err = %v", part2, err)
	}
	_ = activeStream.Close()

	select {
	case err := <-oldDone:
		if err != nil {
			t.Fatalf("old server exited with error after draining: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("old server did not exit after its last active stream finished")
	}

	// 8. A failing successor binary must NOT disrupt the active server (PID 2).
	broken := filepath.Join(dir, "anytls-server.broken")
	if err := os.WriteFile(broken, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(broken, binPath); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(newPID, syscall.SIGUSR2); err != nil {
		t.Fatalf("send SIGUSR2 to successor: %v", err)
	}
	waitNotify("RELOADING=1")
	waitNotify("READY=1")

	stillAliveSess, _ := dialTestAnyTLSSession(t, serverAddr, password)
	defer stillAliveSess.Close()
	stillStream := openTestStreamTo(t, stillAliveSess, echoLn.Addr().String())
	if _, err := stillStream.Write([]byte("ok!!")); err != nil {
		t.Fatal(err)
	}
	okReply := make([]byte, 4)
	if _, err := io.ReadFull(stillStream, okReply); err != nil || string(okReply) != "ok!!" {
		t.Fatalf("post-failed-reload echo = %q, err = %v", okReply, err)
	}
	_ = stillStream.Close()
	_ = stillAliveSess.Close()

	// 9. Clean SIGTERM shutdown of PID 2.
	if err := syscall.Kill(newPID, syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM to successor: %v", err)
	}
	waitNotify("STOPPING=1")
	// Confirm PID 2 exits (or becomes a zombie waiting for an external subreaper)
	// and stops listening on the port.
	exitDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(exitDeadline) {
		if err := syscall.Kill(newPID, 0); err != nil {
			newPID = 0
			break
		}
		if stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", newPID)); err == nil {
			if idx := strings.LastIndex(string(stat), ")"); idx >= 0 && idx+2 < len(stat) && stat[idx+2] == 'Z' {
				newPID = 0
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newPID != 0 {
		t.Fatalf("successor pid %d did not exit after SIGTERM", newPID)
	}
	if conn, err := net.DialTimeout("tcp", serverAddr, 200*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatal("server port still accepting after SIGTERM")
	}
}
