//go:build !unix

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"os/signal"
	"time"

	"github.com/sirupsen/logrus"
)

func openListener(listenAddr string) (net.Listener, bool, error) {
	ln, err := net.Listen("tcp", listenAddr)
	return ln, false, err
}

func serveWithSignals(ctx context.Context, listener net.Listener, _ bool, server *myServer, _, stopDrainTimeout time.Duration) error {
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

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	defer signal.Stop(sigCh)

	select {
	case sig := <-sigCh:
		logrus.Infof("[Server] received %s; draining active sessions (max %s)", sig, stopDrainTimeout)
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
