package session

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"anytls/proxy/padding"

	"github.com/sagernet/sing/common/atomic"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	N "github.com/sagernet/sing/common/network"
)

func TestSessionRoundTripOverNetPipe(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	paddingFactory := newTestPaddingFactory("stop=0")
	serverReady := make(chan *Stream, 1)
	serverErr := make(chan error, 1)

	server := NewServerSession(serverConn, func(stream *Stream) {
		serverReady <- stream
		buf := make([]byte, len("ping"))
		if _, err := io.ReadFull(stream, buf); err != nil {
			serverErr <- err
			return
		}
		if string(buf) != "ping" {
			serverErr <- errors.New("server read unexpected payload")
			return
		}
		if _, err := stream.Write([]byte("pong")); err != nil {
			serverErr <- err
			return
		}
		serverErr <- nil
	}, paddingFactory)
	go server.Run()
	defer server.Close()

	client := NewClientSession(clientConn, paddingFactory)
	client.Run()
	defer client.Close()

	stream, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stream.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}

	select {
	case <-serverReady:
	case <-time.After(time.Second):
		t.Fatal("server did not receive stream")
	}

	buf := make([]byte, len("pong"))
	if _, err = io.ReadFull(stream, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "pong" {
		t.Fatalf("client read %q, want pong", string(buf))
	}

	select {
	case err = <-serverErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("server handler did not finish")
	}
}

func TestSessionUpdatePaddingSchemeIsClientScoped(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	clientPadding := newTestPaddingFactory("stop=0")
	serverPadding := newTestPaddingFactory("stop=1\n0=12-12")

	server := NewServerSession(serverConn, func(stream *Stream) {
		stream.Close()
	}, serverPadding)
	go server.Run()
	defer server.Close()

	client := NewClientSession(clientConn, clientPadding)
	client.Run()
	defer client.Close()

	stream, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stream.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}

	waitFor(t, time.Second, func() bool {
		return clientPadding.Load().Md5 == serverPadding.Load().Md5
	})
}

func TestSessionHandshakeFailurePropagates(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	paddingFactory := newTestPaddingFactory("stop=0")
	server := NewServerSession(serverConn, func(stream *Stream) {
		_ = stream.HandshakeFailure(errors.New("dial failed"))
		stream.Close()
	}, paddingFactory)
	server.peerVersion.Store(2)
	go server.Run()
	defer server.Close()

	client := NewClientSession(clientConn, paddingFactory)
	client.peerVersion.Store(2)
	client.Run()
	defer client.Close()

	stream, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stream.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 1)
	_, err = stream.Read(buf)
	if err == nil || !strings.Contains(err.Error(), "remote: dial failed") {
		t.Fatalf("stream.Read error = %v, want remote dial failure", err)
	}
}

func TestReceiveQueueBackpressurePreservesStreamData(t *testing.T) {
	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()

	paddingFactory := newTestPaddingFactory("stop=0")
	s := NewClientSession(local, paddingFactory)
	defer s.Close()

	stream := newStream(1, s)
	fast := newStream(2, s)
	s.streamLock.Lock()
	s.streams[1] = stream
	s.streams[2] = fast
	s.streamLock.Unlock()

	errCh := make(chan error, 1)
	go func() {
		errCh <- s.recvLoop()
	}()

	streamPayload := []byte("data")
	fastPayload := []byte("fast")
	streamFrame := mustEncodeTestFrame(t, cmdPSH, stream.id, streamPayload)
	fastFrame := mustEncodeTestFrame(t, cmdPSH, fast.id, fastPayload)
	frameCount := streamReceiveQueueSize + 2
	writeDone := make(chan error, 1)
	go func() {
		for i := 0; i < frameCount; i++ {
			if _, err := remote.Write(streamFrame); err != nil {
				writeDone <- err
				return
			}
		}
		_, err := remote.Write(fastFrame)
		writeDone <- err
	}()

	select {
	case err := <-writeDone:
		t.Fatalf("writer was not backpressured by the full receive queue: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	want := strings.Repeat(string(streamPayload), frameCount)
	got := make([]byte, len(want))
	if _, err := io.ReadFull(stream, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Fatalf("stream read %q, want %q", string(got), want)
	}

	buf := make([]byte, len(fastPayload))
	if _, err := io.ReadFull(fast, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != string(fastPayload) {
		t.Fatalf("fast stream read %q, want %q", string(buf), string(fastPayload))
	}
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	if s.IsClosed() {
		t.Fatal("session closed while applying receive backpressure")
	}

	s.Close()
	select {
	case <-errCh:
	case <-time.After(time.Second):
		t.Fatal("recvLoop did not exit")
	}
}

func TestStreamCloseUnblocksFullReceiveQueue(t *testing.T) {
	s := NewClientSession(&discardConn{}, newTestPaddingFactory("stop=0"))
	stream := newStream(1, s)
	for i := 0; i < streamReceiveQueueSize; i++ {
		if !stream.queueIncoming([]byte("queued")) {
			t.Fatal("queueIncoming failed before queue reached capacity")
		}
	}

	queued := make(chan bool, 1)
	go func() {
		queued <- stream.queueIncoming([]byte("blocked"))
	}()
	select {
	case <-queued:
		t.Fatal("queueIncoming did not block on a full receive queue")
	case <-time.After(20 * time.Millisecond):
	}

	closed := make(chan struct{})
	go func() {
		stream.closeLocally()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("stream close was blocked by receive backpressure")
	}
	select {
	case ok := <-queued:
		if ok {
			t.Fatal("queueIncoming succeeded after stream close")
		}
	case <-time.After(time.Second):
		t.Fatal("queueIncoming remained blocked after stream close")
	}
}

func TestInvalidFrameHeaderClosesSession(t *testing.T) {
	tests := []struct {
		name   string
		cmd    byte
		length uint16
	}{
		{name: "unknown command", cmd: 255},
		{name: "FIN with data", cmd: cmdFIN, length: 1},
		{name: "SYN with data", cmd: cmdSYN, length: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			local, remote := net.Pipe()
			defer remote.Close()

			s := NewClientSession(local, newTestPaddingFactory("stop=0"))
			errCh := make(chan error, 1)
			go func() {
				errCh <- s.recvLoop()
			}()

			var hdr rawHeader
			hdr[0] = tt.cmd
			binary.BigEndian.PutUint16(hdr[5:], tt.length)
			if _, err := remote.Write(hdr[:]); err != nil {
				t.Fatal(err)
			}

			select {
			case err := <-errCh:
				if err == nil {
					t.Fatal("recvLoop returned nil error")
				}
			case <-time.After(time.Second):
				t.Fatal("recvLoop did not reject invalid frame")
			}
			if !s.IsClosed() {
				t.Fatal("session remained open after invalid frame")
			}
		})
	}
}

func TestDataWriteErrorClosesSession(t *testing.T) {
	local, remote := net.Pipe()
	remote.Close()

	s := NewClientSession(local, newTestPaddingFactory("stop=0"))
	if _, err := s.writeDataFrame(1, []byte("payload")); err == nil {
		t.Fatal("writeDataFrame succeeded on a closed connection")
	}
	if !s.IsClosed() {
		t.Fatal("session remained reusable after a data write error")
	}
}

func TestStreamWriteDeadlineInterruptsBlockedWrite(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()

	s := NewClientSession(local, newTestPaddingFactory("stop=0"))
	stream := newStream(1, s)
	if err := stream.SetWriteDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	_, err := stream.Write([]byte("blocked"))
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write error = %v, want deadline exceeded", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("blocked Write was not interrupted promptly")
	}
	if !s.IsClosed() {
		t.Fatal("session remained open after an interrupted frame write")
	}
}

func TestSetWriteDeadlineInterruptsPendingWrite(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()

	s := NewClientSession(local, newTestPaddingFactory("stop=0"))
	stream := newStream(1, s)
	writeErr := make(chan error, 1)
	go func() {
		_, err := stream.Write([]byte("blocked"))
		writeErr <- err
	}()

	time.Sleep(10 * time.Millisecond)
	if err := stream.SetWriteDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-writeErr:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("Write error = %v, want deadline exceeded", err)
		}
	case <-time.After(time.Second):
		t.Fatal("pending Write was not interrupted")
	}
}

func TestClearedWriteDeadlineDoesNotInterruptWrite(t *testing.T) {
	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()

	s := NewClientSession(local, newTestPaddingFactory("stop=0"))
	stream := newStream(1, s)
	if err := stream.SetWriteDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	writeErr := make(chan error, 1)
	go func() {
		_, err := stream.Write([]byte("payload"))
		writeErr <- err
	}()
	time.Sleep(10 * time.Millisecond)
	if err := stream.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}

	go io.CopyN(io.Discard, remote, int64(len("payload")+headerOverHeadSize))
	select {
	case err := <-writeErr:
		if err != nil {
			t.Fatalf("Write failed after clearing deadline: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Write did not finish after clearing deadline")
	}
	if s.IsClosed() {
		t.Fatal("session closed after clearing write deadline")
	}
}

func TestStreamReadPartialChunks(t *testing.T) {
	s := NewClientSession(&discardConn{}, newTestPaddingFactory("stop=0"))
	stream := newStream(1, s)
	defer stream.closeLocally()
	if !stream.queueIncoming([]byte("abcdef")) {
		t.Fatal("queueIncoming failed")
	}

	buffer := make([]byte, 2)
	var got string
	for range 3 {
		n, err := stream.Read(buffer)
		if err != nil {
			t.Fatal(err)
		}
		got += string(buffer[:n])
	}
	if got != "abcdef" {
		t.Fatalf("partial reads = %q, want abcdef", got)
	}
}

func TestIdleSessionHeapReturnsHighestSequence(t *testing.T) {
	client := &Client{}
	for _, seq := range []uint64{2, 5, 1, 4, 3} {
		session := NewClientSession(&discardConn{}, newTestPaddingFactory("stop=0"))
		session.seq = seq
		client.putIdleSession(session)
	}
	for want := uint64(5); want > 0; want-- {
		session := client.getIdleSession()
		if session == nil || session.seq != want {
			t.Fatalf("getIdleSession sequence = %v, want %d", session, want)
		}
	}
}

func TestIdleCleanupKeepsNewestMinimum(t *testing.T) {
	client := &Client{minIdleSession: 2}
	for seq := uint64(1); seq <= 5; seq++ {
		session := NewClientSession(&discardConn{}, newTestPaddingFactory("stop=0"))
		session.seq = seq
		client.putIdleSession(session)
	}
	client.idleCleanupExpTime(time.Now().Add(time.Hour))

	for _, want := range []uint64{5, 4} {
		session := client.getIdleSession()
		if session == nil || session.seq != want {
			t.Fatalf("remaining session sequence = %v, want %d", session, want)
		}
	}
	if session := client.getIdleSession(); session != nil {
		t.Fatalf("unexpected extra idle session: %d", session.seq)
	}
}

func TestClientPrewarmCreatesIdleSessions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := NewClient(ctx, func(context.Context) (net.Conn, error) {
		return newBlockingTestConn(), nil
	}, newTestPaddingFactory("stop=0"), time.Hour, time.Hour, 0)
	defer client.Close()

	if err := client.Prewarm(ctx, 3); err != nil {
		t.Fatal(err)
	}
	for want := uint64(3); want > 0; want-- {
		session := client.getIdleSession()
		if session == nil || session.seq != want {
			t.Fatalf("prewarmed session sequence = %v, want %d", session, want)
		}
	}
}

func TestStreamExtendedBufferIO(t *testing.T) {
	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()

	s := NewClientSession(local, newTestPaddingFactory("stop=0"))
	stream := newStream(7, s)
	payload := []byte("payload")
	writeBuffer := buf.NewSize(headerOverHeadSize + len(payload))
	writeBuffer.Resize(headerOverHeadSize, 0)
	_, _ = writeBuffer.Write(payload)
	writeErr := make(chan error, 1)
	go func() {
		writeErr <- stream.WriteBuffer(writeBuffer)
	}()

	frame := readTestFrame(t, remote)
	if frame.cmd != cmdPSH || frame.sid != stream.id || string(frame.data) != string(payload) {
		t.Fatalf("WriteBuffer frame = command %d stream %d data %q", frame.cmd, frame.sid, frame.data)
	}
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}

	if !stream.queueIncoming([]byte("response")) {
		t.Fatal("queueIncoming failed")
	}
	readBuffer := buf.NewSize(32)
	defer readBuffer.Release()
	if err := stream.ReadBuffer(readBuffer); err != nil {
		t.Fatal(err)
	}
	if got := string(readBuffer.Bytes()); got != "response" {
		t.Fatalf("ReadBuffer data = %q, want response", got)
	}
}

func TestRemoteFINDrainsQueuedData(t *testing.T) {
	s := NewClientSession(&discardConn{}, newTestPaddingFactory("stop=0"))
	stream := newStream(1, s)
	if !stream.queueIncoming([]byte("final payload")) {
		t.Fatal("queueIncoming failed")
	}
	stream.closeRemotely()

	data, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(data); got != "final payload" {
		t.Fatalf("drained data = %q, want final payload", got)
	}
	_ = stream.Close()
}

func TestWriteDataFrameSplitsLargePayload(t *testing.T) {
	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()

	paddingFactory := newTestPaddingFactory("stop=0")

	s := NewClientSession(local, paddingFactory)
	payload := make([]byte, maxFrameDataLen+10)
	for i := range payload {
		payload[i] = byte(i)
	}

	errCh := make(chan error, 1)
	go func() {
		n, err := s.writeDataFrame(42, payload)
		if n != len(payload) {
			t.Errorf("writeDataFrame wrote %d bytes, want %d", n, len(payload))
		}
		errCh <- err
	}()

	got := readTestFrame(t, remote)
	if got.cmd != cmdPSH {
		t.Fatalf("first command = %d, want %d", got.cmd, cmdPSH)
	}
	if got.sid != 42 {
		t.Fatalf("first stream id = %d, want 42", got.sid)
	}
	if len(got.data) != maxFrameDataLen {
		t.Fatalf("first frame length = %d, want %d", len(got.data), maxFrameDataLen)
	}
	if string(got.data) != string(payload[:maxFrameDataLen]) {
		t.Fatal("first frame payload mismatch")
	}

	got = readTestFrame(t, remote)
	if got.cmd != cmdPSH {
		t.Fatalf("second command = %d, want %d", got.cmd, cmdPSH)
	}
	if got.sid != 42 {
		t.Fatalf("second stream id = %d, want 42", got.sid)
	}
	if len(got.data) != 10 {
		t.Fatalf("second frame length = %d, want 10", len(got.data))
	}
	if string(got.data) != string(payload[maxFrameDataLen:]) {
		t.Fatal("second frame payload mismatch")
	}

	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
}

func TestCreateStreamRetriesStaleIdleSession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var dials int
	var mu sync.Mutex
	client := NewClient(ctx, func(context.Context) (net.Conn, error) {
		mu.Lock()
		dials++
		mu.Unlock()
		return newBlockingTestConn(), nil
	}, newTestPaddingFactory("stop=0"), time.Hour, time.Hour, 0)
	defer client.Close()

	// Insert a stale idle session whose underlying write fails.
	stale := NewClientSession(&failingWriteConn{blockingTestConn: newBlockingTestConn()}, newTestPaddingFactory("stop=0"))
	stale.seq = 99
	stale.streamId.Store(1) // simulate already-used session (buffering=false)
	client.putIdleSession(stale)

	conn, err := client.CreateStream(ctx)
	if err != nil {
		t.Fatalf("CreateStream failed instead of retrying stale idle session: %v", err)
	}
	defer conn.Close()

	if !stale.IsClosed() {
		t.Fatal("stale idle session was not closed")
	}
	mu.Lock()
	gotDials := dials
	mu.Unlock()
	if gotDials != 1 {
		t.Fatalf("dial count = %d, want 1", gotDials)
	}
}

func TestIdleCleanupProbesRetainedSessionsAndEvictsDead(t *testing.T) {
	paddingFactory := newTestPaddingFactory("stop=0")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	client := NewClient(ctx, func(context.Context) (net.Conn, error) {
		return newBlockingTestConn(), nil
	}, paddingFactory, time.Hour, time.Hour, 2)
	client.idlePingTimeout = 40 * time.Millisecond
	defer client.Close()

	// Live v2 session backed by a real server session.
	liveClientConn, liveServerConn := net.Pipe()
	defer liveClientConn.Close()
	defer liveServerConn.Close()
	liveServer := NewServerSession(liveServerConn, func(stream *Stream) { stream.Close() }, paddingFactory)
	go liveServer.Run()
	defer liveServer.Close()

	live := NewClientSession(liveClientConn, paddingFactory)
	live.seq = 1
	live.Run()
	defer live.Close()
	stream, err := live.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, func() bool {
		return live.peerVersion.Load() >= 2
	})
	_ = stream.Close()
	client.putIdleSession(live)

	// Dead v2 session whose peer never replies to heartbeats.
	dead := NewClientSession(newBlockingTestConn(), paddingFactory)
	dead.seq = 2
	dead.peerVersion.Store(2)
	dead.streamId.Store(1)
	dead.dieHook = func() {
		client.idleSessionLock.Lock()
		if dead.idleIndex >= 0 {
			client.removeIdleSessionLocked(dead.idleIndex)
		}
		client.idleSessionLock.Unlock()
	}
	client.putIdleSession(dead)

	client.idleCleanupExpTime(time.Now().Add(time.Hour))

	waitFor(t, time.Second, func() bool {
		return dead.IsClosed()
	})
	if live.IsClosed() {
		t.Fatal("live retained idle session was closed by heartbeat probe")
	}
	got := client.getIdleSession()
	if got != live {
		t.Fatalf("remaining idle session = %v, want live session", got)
	}
}

type failingWriteConn struct {
	*blockingTestConn
}

func (*failingWriteConn) Write([]byte) (int, error) {
	return 0, io.ErrClosedPipe
}

type writeCountingConn struct {
	net.Conn
	mu     sync.Mutex
	writes int
}

func (c *writeCountingConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	c.writes++
	c.mu.Unlock()
	return c.Conn.Write(p)
}

func (c *writeCountingConn) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writes
}

func TestOpenStreamWithDataCoalescesWrites(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	counting := &writeCountingConn{Conn: clientConn}
	paddingFactory := newTestPaddingFactory("stop=0")

	received := make(chan string, 2)
	server := NewServerSession(serverConn, func(stream *Stream) {
		defer stream.Close()
		data := make([]byte, 5)
		if _, err := io.ReadFull(stream, data); err != nil {
			t.Errorf("server ReadFull: %v", err)
			return
		}
		received <- string(data)
		_ = stream.HandshakeSuccess()
	}, paddingFactory)
	go server.Run()
	defer server.Close()

	client := NewClientSession(counting, paddingFactory)
	client.Run()
	defer client.Close()

	// First stream: cmdSettings + cmdSYN + cmdPSH("addr1") in a single write.
	s1, err := client.OpenStreamWithData([]byte("addr1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := counting.count(); got != 1 {
		t.Fatalf("writes after first OpenStreamWithData = %d, want 1", got)
	}
	if got := <-received; got != "addr1" {
		t.Fatalf("server received %q, want addr1", got)
	}
	waitFor(t, time.Second, func() bool {
		return client.peerVersion.Load() >= 2
	})

	writesBeforeSecond := counting.count()
	// Reused session stream: cmdSYN + cmdPSH("addr2") in a single write.
	s2, err := client.OpenStreamWithData([]byte("addr2"))
	if err != nil {
		t.Fatal(err)
	}
	if got := counting.count() - writesBeforeSecond; got != 1 {
		t.Fatalf("writes for reused OpenStreamWithData = %d, want 1", got)
	}
	if got := <-received; got != "addr2" {
		t.Fatalf("server received %q, want addr2", got)
	}
	_ = s1.Close()
	_ = s2.Close()
}

func TestStreamReadWaiterZeroCopyAndFallback(t *testing.T) {
	s := NewClientSession(&discardConn{}, newTestPaddingFactory("stop=0"))
	stream := newStream(1, s)
	defer stream.closeLocally()

	if !stream.InitializeReadWaiter(N.ReadWaitOptions{FrontHeadroom: 4}) {
		t.Fatal("InitializeReadWaiter with headroom returned needCopy=false")
	}
	if stream.readWaitEnabled.Load() {
		t.Fatal("readWaitEnabled should remain false when headroom is requested")
	}
	if stream.InitializeReadWaiter(N.ReadWaitOptions{}) {
		t.Fatal("InitializeReadWaiter without headroom returned needCopy=true")
	}
	if !stream.readWaitEnabled.Load() {
		t.Fatal("readWaitEnabled should be true after zero-headroom init")
	}

	// Queue a non-Buffer chunk (simulating data arrived before init), read 2 bytes,
	// then queue a managed *buf.Buffer chunk and verify WaitReadBuffer drains both in order.
	if !stream.queueIncoming([]byte("hello")) {
		t.Fatal("queueIncoming failed")
	}
	partial := make([]byte, 2)
	if _, err := io.ReadFull(stream, partial); err != nil {
		t.Fatal(err)
	}
	if string(partial) != "he" {
		t.Fatalf("partial read = %q, want he", partial)
	}

	directBuf := buf.NewSize(6)
	_, _ = directBuf.Write([]byte(" world"))
	if !stream.queueIncomingBuffer(directBuf) {
		t.Fatal("queueIncomingBuffer failed")
	}
	stream.closeRemotely()

	var out strings.Builder
	n, err := bufio.Copy(&out, stream)
	if err != nil {
		t.Fatal(err)
	}
	if n != 9 || out.String() != "llo world" {
		t.Fatalf("bufio.Copy wrote %d bytes %q, want 9 %q", n, out.String(), "llo world")
	}
}

func TestSessionRecvLoopWithReadWaiterCopy(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	paddingFactory := newTestPaddingFactory("stop=0")
	payload := strings.Repeat("0123456789abcdef", 2048) // 32 KiB
	serverErr := make(chan error, 1)

	server := NewServerSession(serverConn, func(stream *Stream) {
		defer stream.Close()
		_, err := stream.Write([]byte(payload))
		serverErr <- err
	}, paddingFactory)
	go server.Run()
	defer server.Close()

	client := NewClientSession(clientConn, paddingFactory)
	client.Run()
	defer client.Close()

	stream, err := client.OpenStreamWithData([]byte("go"))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	var dst strings.Builder
	n, err := bufio.Copy(&dst, stream)
	if err != nil {
		t.Fatal(err)
	}
	if n != int64(len(payload)) || dst.String() != payload {
		t.Fatalf("copied %d bytes, want %d", n, len(payload))
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
}

func TestSessionDrainClosesIdleImmediately(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	paddingFactory := newTestPaddingFactory("stop=0")
	serverDone := make(chan struct{})
	server := NewServerSession(serverConn, func(stream *Stream) { stream.Close() }, paddingFactory)
	go func() {
		server.Run()
		close(serverDone)
	}()

	server.Drain()
	select {
	case <-serverDone:
	case <-time.After(time.Second):
		t.Fatal("idle session did not close on Drain")
	}
	if !server.IsClosed() {
		t.Fatal("idle session still open after Drain")
	}
}

func TestSessionDrainFinishesActiveStreamAndRefusesNew(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	paddingFactory := newTestPaddingFactory("stop=0")
	started := make(chan struct{})
	release := make(chan struct{})
	serverDone := make(chan struct{})
	serverErr := make(chan error, 1)

	server := NewServerSession(serverConn, func(stream *Stream) {
		defer stream.Close()
		buf := make([]byte, 4)
		if _, err := io.ReadFull(stream, buf); err != nil {
			serverErr <- err
			return
		}
		_ = stream.HandshakeSuccess()
		close(started)
		<-release
		_, err := stream.Write([]byte("done"))
		serverErr <- err
	}, paddingFactory)
	go func() {
		server.Run()
		close(serverDone)
	}()

	client := NewClientSession(clientConn, paddingFactory)
	client.Run()
	defer client.Close()

	active, err := client.OpenStreamWithData([]byte("ping"))
	if err != nil {
		t.Fatal(err)
	}
	<-started
	waitFor(t, time.Second, func() bool {
		return client.peerVersion.Load() >= 2
	})

	// Start draining while the active stream is in flight.
	server.Drain()
	if server.IsClosed() {
		t.Fatal("draining session closed while an active stream was running")
	}

	// A new stream opened on the draining session must be refused without
	// disrupting the active stream.
	rejected, err := client.OpenStreamWithData([]byte("more"))
	if err != nil {
		t.Fatal(err)
	}
	var one [1]byte
	if _, err := rejected.Read(one[:]); err == nil || !strings.Contains(err.Error(), "server draining") {
		t.Fatalf("rejected stream Read error = %v, want server draining", err)
	}

	// Let the active stream finish; it must deliver its full response and then
	// close the draining session automatically.
	close(release)
	reply := make([]byte, 4)
	if _, err := io.ReadFull(active, reply); err != nil {
		t.Fatalf("active stream interrupted by drain: %v", err)
	}
	if string(reply) != "done" {
		t.Fatalf("active stream reply = %q, want done", reply)
	}
	_ = active.Close()

	select {
	case <-serverDone:
	case <-time.After(time.Second):
		t.Fatal("draining session did not close after active stream completed")
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
}

func mustEncodeTestFrame(t *testing.T, cmd byte, sid uint32, data []byte) []byte {
	t.Helper()

	buffer, err := encodeFrameRaw(cmd, sid, data)
	if err != nil {
		t.Fatal(err)
	}
	defer buffer.Release()

	encoded := make([]byte, len(buffer.Bytes()))
	copy(encoded, buffer.Bytes())
	return encoded
}

func newTestPaddingFactory(scheme string) *atomic.TypedValue[*padding.PaddingFactory] {
	factory := &atomic.TypedValue[*padding.PaddingFactory]{}
	factory.Store(padding.NewPaddingFactory([]byte(scheme)))
	return factory
}

func waitFor(t *testing.T, timeout time.Duration, ready func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}

type testFrame struct {
	cmd  byte
	sid  uint32
	data []byte
}

type blockingTestConn struct {
	done chan struct{}
	once sync.Once
}

func newBlockingTestConn() *blockingTestConn {
	return &blockingTestConn{done: make(chan struct{})}
}

func (c *blockingTestConn) Read([]byte) (int, error) {
	<-c.done
	return 0, io.EOF
}

func (*blockingTestConn) Write(p []byte) (int, error)      { return len(p), nil }
func (c *blockingTestConn) Close() error                   { c.once.Do(func() { close(c.done) }); return nil }
func (*blockingTestConn) LocalAddr() net.Addr              { return nil }
func (*blockingTestConn) RemoteAddr() net.Addr             { return nil }
func (*blockingTestConn) SetDeadline(time.Time) error      { return nil }
func (*blockingTestConn) SetReadDeadline(time.Time) error  { return nil }
func (*blockingTestConn) SetWriteDeadline(time.Time) error { return nil }

func readTestFrame(t *testing.T, r io.Reader) testFrame {
	t.Helper()

	var hdr rawHeader
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, hdr.Length())
	if _, err := io.ReadFull(r, data); err != nil {
		t.Fatal(err)
	}
	return testFrame{
		cmd:  hdr.Cmd(),
		sid:  binary.BigEndian.Uint32(hdr[1:5]),
		data: data,
	}
}
