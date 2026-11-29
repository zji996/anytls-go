//go:build unix

package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"
)

const (
	envInheritListenFD = "ANYTLS_INHERIT_LISTEN_FD"
	envReadyPipeFD     = "ANYTLS_READY_PIPE_FD"
	reloadReadyTimeout = 10 * time.Second
)

func openListener(listenAddr string) (net.Listener, bool, error) {
	rawFD := strings.TrimSpace(os.Getenv(envInheritListenFD))
	if rawFD == "" {
		ln, err := net.Listen("tcp", listenAddr)
		return ln, false, err
	}
	_ = os.Unsetenv(envInheritListenFD)

	fd, err := strconv.Atoi(rawFD)
	if err != nil || fd < 3 {
		return nil, false, fmt.Errorf("invalid %s=%q", envInheritListenFD, rawFD)
	}
	f := os.NewFile(uintptr(fd), "anytls-inherited-listener")
	if f == nil {
		return nil, false, fmt.Errorf("failed to wrap inherited fd %d", fd)
	}
	ln, err := net.FileListener(f)
	_ = f.Close()
	if err != nil {
		return nil, false, fmt.Errorf("adopt inherited listener fd %d: %w", fd, err)
	}
	return ln, true, nil
}

func serveWithSignals(ctx context.Context, listener net.Listener, inherited bool, server *myServer, drainTimeout, stopDrainTimeout time.Duration) error {
	acceptErrCh := make(chan error, 1)
	go func() {
		for {
			c, err := listener.Accept()
			if err != nil {
				acceptErrCh <- err
				return
			}
			server.serveConn(ctx, c)
		}
	}()

	notifyReady(inherited)

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT, syscall.SIGUSR2)
	defer signal.Stop(sigCh)

	for {
		select {
		case sig := <-sigCh:
			if sig == syscall.SIGUSR2 {
				_ = notifySystemd(reloadingState())
				childPID, err := spawnSuccessor(listener, reloadReadyTimeout)
				if err != nil {
					logrus.Errorf("[Server] hot reload failed, keeping current process active: %v", err)
					_ = notifySystemd("READY=1")
					continue
				}
				logrus.Infof("[Server] hot reload handed off listener to pid %d; draining active sessions (max %s)", childPID, drainTimeout)
				_ = listener.Close()
				server.BeginDrain()
				server.WaitDrain(drainTimeout)
				return nil
			}
			logrus.Infof("[Server] received %s; draining active sessions (max %s)", sig, stopDrainTimeout)
			_ = notifySystemd("STOPPING=1")
			_ = listener.Close()
			server.BeginDrain()
			server.WaitDrain(stopDrainTimeout)
			return nil
		case err := <-acceptErrCh:
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
	}
}

func notifyReady(inherited bool) {
	if inherited {
		if err := notifySystemd(fmt.Sprintf("MAINPID=%d\nREADY=1", os.Getpid())); err != nil {
			logrus.Warnln("[Server] sd_notify MAINPID/READY:", err)
		}
	} else {
		if err := notifySystemd("READY=1"); err != nil {
			logrus.Warnln("[Server] sd_notify READY:", err)
		}
	}

	rawFD := strings.TrimSpace(os.Getenv(envReadyPipeFD))
	if rawFD == "" {
		return
	}
	_ = os.Unsetenv(envReadyPipeFD)
	fd, err := strconv.Atoi(rawFD)
	if err != nil || fd < 3 {
		return
	}
	pipeFile := os.NewFile(uintptr(fd), "anytls-ready-pipe")
	if pipeFile == nil {
		return
	}
	_, _ = pipeFile.WriteString("OK\n")
	_ = pipeFile.Close()
}

func reloadingState() string {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err == nil {
		usec := int64(ts.Sec)*1_000_000 + int64(ts.Nsec)/1_000
		return fmt.Sprintf("RELOADING=1\nMONOTONIC_USEC=%d", usec)
	}
	return "RELOADING=1"
}

func notifySystemd(state string) error {
	sock := os.Getenv("NOTIFY_SOCKET")
	if sock == "" {
		return nil
	}
	if strings.HasPrefix(sock, "@") {
		sock = "\x00" + sock[1:]
	}
	conn, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: sock, Net: "unixgram"})
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = conn.Write([]byte(state))
	return err
}

func resolveExecutablePath() (string, error) {
	if len(os.Args) > 0 && filepath.IsAbs(os.Args[0]) {
		if info, err := os.Stat(os.Args[0]); err == nil && !info.IsDir() {
			return os.Args[0], nil
		}
	}
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(exe, " (deleted)"), nil
}

func dupListenerFile(listener net.Listener) (*os.File, error) {
	sc, ok := listener.(syscall.Conn)
	if !ok {
		return nil, fmt.Errorf("listener %T does not support SyscallConn()", listener)
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return nil, fmt.Errorf("get raw listener conn: %w", err)
	}
	var dupFD int
	var dupErr error
	if err := raw.Control(func(fd uintptr) {
		// F_DUPFD_CLOEXEC duplicates the listener without calling
		// (*TCPListener).File(), which would clear O_NONBLOCK on the
		// shared socket description and block future listener.Close().
		dupFD, dupErr = unix.FcntlInt(fd, unix.F_DUPFD_CLOEXEC, 0)
	}); err != nil {
		return nil, fmt.Errorf("control listener fd: %w", err)
	}
	if dupErr != nil {
		return nil, fmt.Errorf("dup listener fd: %w", dupErr)
	}
	return os.NewFile(uintptr(dupFD), "anytls-dup-listener"), nil
}

func spawnSuccessor(listener net.Listener, timeout time.Duration) (int, error) {
	lnFile, err := dupListenerFile(listener)
	if err != nil {
		return 0, err
	}
	defer lnFile.Close()

	readyR, readyW, err := os.Pipe()
	if err != nil {
		return 0, fmt.Errorf("create readiness pipe: %w", err)
	}
	defer readyR.Close()

	exePath, err := resolveExecutablePath()
	if err != nil {
		_ = readyW.Close()
		return 0, fmt.Errorf("resolve executable: %w", err)
	}

	childEnv := make([]string, 0, len(os.Environ())+2)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, envInheritListenFD+"=") || strings.HasPrefix(kv, envReadyPipeFD+"=") {
			continue
		}
		childEnv = append(childEnv, kv)
	}
	childEnv = append(childEnv, envInheritListenFD+"=3", envReadyPipeFD+"=4")

	cmd := exec.Command(exePath, os.Args[1:]...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = childEnv
	cmd.ExtraFiles = []*os.File{lnFile, readyW}

	if err := cmd.Start(); err != nil {
		_ = readyW.Close()
		return 0, fmt.Errorf("start successor %s: %w", exePath, err)
	}
	_ = readyW.Close()

	readyCh := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(readyR).ReadString('\n')
		readyCh <- line
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case line := <-readyCh:
		if line == "OK\n" {
			childPID := cmd.Process.Pid
			_ = cmd.Process.Release()
			return childPID, nil
		}
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return 0, fmt.Errorf("successor exited before ready (got %q)", strings.TrimSpace(line))
	case <-timer.C:
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = readyR.Close()
		<-readyCh
		return 0, fmt.Errorf("timed out after %s waiting for successor", timeout)
	}
}
