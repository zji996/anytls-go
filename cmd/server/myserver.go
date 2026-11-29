package main

import (
	"anytls/proxy/session"
	"context"
	"crypto/tls"
	"net"
	"sync"
	"time"
)

type myServer struct {
	tlsConfig    *tls.Config
	fallbackAddr string
	dedupBackend string

	mu       sync.Mutex
	draining bool
	conns    map[net.Conn]struct{}
	sessions map[*session.Session]struct{}
	wg       sync.WaitGroup
}

func NewMyServer(tlsConfig *tls.Config, fallbackAddr, dedupBackend string) *myServer {
	return &myServer{
		tlsConfig:    tlsConfig,
		fallbackAddr: fallbackAddr,
		dedupBackend: dedupBackend,
		conns:        make(map[net.Conn]struct{}),
		sessions:     make(map[*session.Session]struct{}),
	}
}

func (s *myServer) serveConn(ctx context.Context, c net.Conn) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		handleTcpConnection(ctx, c, s)
	}()
}

func (s *myServer) trackConn(c net.Conn) func() {
	s.mu.Lock()
	s.conns[c] = struct{}{}
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	}
}

func (s *myServer) trackSession(sess *session.Session) func() {
	s.mu.Lock()
	s.sessions[sess] = struct{}{}
	draining := s.draining
	s.mu.Unlock()
	if draining {
		sess.Drain()
	}
	return func() {
		s.mu.Lock()
		delete(s.sessions, sess)
		s.mu.Unlock()
	}
}

func (s *myServer) BeginDrain() {
	s.mu.Lock()
	s.draining = true
	sessions := make([]*session.Session, 0, len(s.sessions))
	for sess := range s.sessions {
		sessions = append(sessions, sess)
	}
	s.mu.Unlock()

	for _, sess := range sessions {
		sess.Drain()
	}
}

func (s *myServer) WaitDrain(timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	if timeout <= 0 {
		s.forceCloseAll()
		<-done
		return
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
		s.forceCloseAll()
		<-done
	}
}

func (s *myServer) forceCloseAll() {
	s.mu.Lock()
	sessions := make([]*session.Session, 0, len(s.sessions))
	for sess := range s.sessions {
		sessions = append(sessions, sess)
	}
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	for _, sess := range sessions {
		_ = sess.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
}
