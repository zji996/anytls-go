package session

import (
	"anytls/proxy/padding"
	"anytls/util"
	"crypto/md5"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	randv2 "math/rand/v2"
	"net"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	"github.com/sagernet/sing/common/atomic"
	"github.com/sagernet/sing/common/buf"
	"github.com/sirupsen/logrus"
)

var clientDebugPaddingScheme = os.Getenv("CLIENT_DEBUG_PADDING_SCHEME") == "1"

type Session struct {
	conn     net.Conn
	connLock sync.Mutex

	streams    map[uint32]*Stream
	streamId   atomic.Uint32
	streamLock sync.RWMutex

	dieOnce sync.Once
	die     chan struct{}
	dieHook func()

	synDone     func()
	synDoneLock sync.Mutex

	heartSeq    atomic.Uint32
	heartLock   sync.Mutex
	heartWaitID uint32
	heartWaitCh chan struct{}

	// pool
	seq        uint64
	idleSince  time.Time
	idleIndex  int
	padding    *atomic.TypedValue[*padding.PaddingFactory]
	paddingRNG randv2.ChaCha8
	paddingBuf [16]int

	peerVersion atomic.Uint32

	// client
	isClient    bool
	sendPadding bool
	buffering   bool
	buffer      []byte
	pktCounter  atomic.Uint32

	// server
	onNewStream    func(stream *Stream)
	draining       atomic.Bool
	activeHandlers atomic.Int32
}

func NewClientSession(conn net.Conn, _padding *atomic.TypedValue[*padding.PaddingFactory]) *Session {
	var randomSeed [32]byte
	_, _ = rand.Read(randomSeed[:])
	s := &Session{
		conn:        conn,
		isClient:    true,
		sendPadding: true,
		padding:     _padding,
		idleIndex:   -1,
		paddingRNG:  *randv2.NewChaCha8(randomSeed),
	}
	s.die = make(chan struct{})
	s.streams = make(map[uint32]*Stream)
	return s
}

func NewServerSession(conn net.Conn, onNewStream func(stream *Stream), _padding *atomic.TypedValue[*padding.PaddingFactory]) *Session {
	s := &Session{
		conn:        conn,
		onNewStream: onNewStream,
		padding:     _padding,
		idleIndex:   -1,
	}
	s.die = make(chan struct{})
	s.streams = make(map[uint32]*Stream)
	return s
}

func (s *Session) Run() {
	if !s.isClient {
		s.recvLoop()
		return
	}

	settings := util.StringMap{
		"v":           "2",
		"client":      util.ProgramVersionName,
		"padding-md5": s.padding.Load().Md5,
	}
	f := newFrame(cmdSettings, 0)
	f.data = settings.ToBytes()
	s.buffering = true
	s.buffer = make([]byte, 0, 512)
	s.writeControlFrame(f)

	go s.recvLoop()
}

// IsClosed does a safe check to see if we have shutdown
func (s *Session) IsClosed() bool {
	select {
	case <-s.die:
		return true
	default:
		return false
	}
}

// Drain marks the session as draining: idle sessions close immediately, active
// streams finish normally and close the session once the last stream completes,
// and new streams are refused.
func (s *Session) Drain() {
	s.draining.Store(true)
	s.closeIfDrained()
}

func (s *Session) closeIfDrained() {
	s.streamLock.Lock()
	drained := len(s.streams) == 0 && s.activeHandlers.Load() == 0
	s.streamLock.Unlock()
	if drained {
		_ = s.Close()
	}
}

// Close is used to close the session and all streams.
func (s *Session) Close() error {
	var once bool
	s.dieOnce.Do(func() {
		close(s.die)
		once = true
	})
	if once {
		if s.dieHook != nil {
			s.dieHook()
			s.dieHook = nil
		}
		s.streamLock.Lock()
		for _, stream := range s.streams {
			stream.closeLocally()
		}
		clear(s.streams)
		s.streamLock.Unlock()
		return s.conn.Close()
	} else {
		return io.ErrClosedPipe
	}
}

// OpenStream is used to create a new stream for CLIENT
func (s *Session) OpenStream() (*Stream, error) {
	return s.openStream(nil)
}

// OpenStreamWithData creates a new stream and coalesces cmdSYN with an initial
// cmdPSH payload (such as the target Socksaddr) into a single underlying write.
func (s *Session) OpenStreamWithData(initialData []byte) (*Stream, error) {
	return s.openStream(initialData)
}

func (s *Session) openStream(initialData []byte) (*Stream, error) {
	if s.IsClosed() {
		return nil, io.ErrClosedPipe
	}
	if len(initialData) > maxFrameDataLen {
		return nil, fmt.Errorf("frame data too large: %d", len(initialData))
	}

	sid := s.streamId.Add(1)
	stream := newStream(sid, s)

	//logrus.Debugln("stream open", sid, s.streams)

	s.streamLock.Lock()
	select {
	case <-s.die:
		s.streamLock.Unlock()
		return nil, io.ErrClosedPipe
	default:
		s.streams[sid] = stream
	}
	s.streamLock.Unlock()

	if sid >= 2 && s.peerVersion.Load() >= 2 {
		s.synDoneLock.Lock()
		if s.synDone != nil {
			s.synDone()
		}
		s.synDone = util.NewDeadlineWatcher(time.Second*3, func() {
			s.Close()
		})
		s.synDoneLock.Unlock()
	}

	var err error
	if len(initialData) == 0 {
		_, err = s.writeControlFrame(newFrame(cmdSYN, sid))
		if err == nil {
			s.connLock.Lock()
			s.buffering = false // proxy Write its SocksAddr to flush the buffer
			s.connLock.Unlock()
		}
	} else {
		err = s.writeSynWithData(sid, initialData)
	}
	if err != nil {
		s.streamLock.Lock()
		delete(s.streams, sid)
		s.streamLock.Unlock()
		return nil, err
	}

	select {
	case <-s.die:
		return nil, io.ErrClosedPipe
	default:
		return stream, nil
	}
}

func (s *Session) recvLoop() error {
	defer func() {
		if r := recover(); r != nil {
			logrus.Errorln("[BUG]", r, string(debug.Stack()))
		}
	}()
	defer s.Close()

	var receivedSettingsFromClient bool
	var hdr rawHeader

	for {
		if s.IsClosed() {
			return io.ErrClosedPipe
		}
		// read header first
		if _, err := io.ReadFull(s.conn, hdr[:]); err == nil {
			if err := validateFrameHeader(hdr); err != nil {
				return err
			}
			sid := hdr.StreamID()
			switch hdr.Cmd() {
			case cmdPSH:
				if payloadLen := int(hdr.Length()); payloadLen > 0 {
					s.streamLock.RLock()
					stream, ok := s.streams[sid]
					s.streamLock.RUnlock()
					if ok && stream.readWaitEnabled.Load() {
						buffer := buf.NewSize(payloadLen)
						if _, err := io.ReadFull(s.conn, buffer.Extend(payloadLen)); err == nil {
							if !stream.queueIncomingBuffer(buffer) {
								buffer.Release()
							}
						} else {
							buffer.Release()
							return err
						}
					} else {
						buffer := buf.Get(payloadLen)
						if _, err := io.ReadFull(s.conn, buffer); err == nil {
							if !ok {
								s.streamLock.RLock()
								stream, ok = s.streams[sid]
								s.streamLock.RUnlock()
							}
							if ok {
								if stream.queueIncomingPooled(buffer) {
									buffer = nil
								}
							}
							if buffer != nil {
								_ = buf.Put(buffer)
							}
						} else {
							_ = buf.Put(buffer)
							return err
						}
					}
				}
			case cmdSYN: // should be server only
				if !s.isClient && !receivedSettingsFromClient {
					f := newFrame(cmdAlert, 0)
					f.data = []byte("client did not send its settings")
					s.writeControlFrame(f)
					return nil
				}
				s.streamLock.Lock()
				if s.draining.Load() {
					empty := len(s.streams) == 0 && s.activeHandlers.Load() == 0
					s.streamLock.Unlock()
					if empty {
						_ = s.Close()
						return nil
					}
					if s.peerVersion.Load() >= 2 {
						f := newFrame(cmdSYNACK, sid)
						f.data = []byte("server draining")
						_, _ = s.writeControlFrame(f)
					} else {
						_, _ = s.writeControlFrame(newFrame(cmdFIN, sid))
					}
					continue
				}
				if _, ok := s.streams[sid]; !ok {
					stream := newStream(sid, s)
					s.streams[sid] = stream
					s.activeHandlers.Add(1)
					go func() {
						defer func() {
							if s.activeHandlers.Add(-1) == 0 && s.draining.Load() {
								s.closeIfDrained()
							}
						}()
						if s.onNewStream != nil {
							s.onNewStream(stream)
						} else {
							stream.Close()
						}
					}()
				}
				s.streamLock.Unlock()
			case cmdSYNACK: // should be client only
				s.synDoneLock.Lock()
				if s.synDone != nil {
					s.synDone()
					s.synDone = nil
				}
				s.synDoneLock.Unlock()
				if hdr.Length() > 0 {
					buffer := buf.Get(int(hdr.Length()))
					if _, err := io.ReadFull(s.conn, buffer); err != nil {
						buf.Put(buffer)
						return err
					}
					// report error
					s.streamLock.RLock()
					stream, ok := s.streams[sid]
					s.streamLock.RUnlock()
					if ok {
						stream.closeWithError(newRemoteError(string(buffer)))
					}
					buf.Put(buffer)
				}
			case cmdFIN:
				s.streamLock.Lock()
				stream, ok := s.streams[sid]
				delete(s.streams, sid)
				s.streamLock.Unlock()
				if ok {
					stream.closeRemotely()
				}
				if s.draining.Load() {
					s.closeIfDrained()
				}
				//logrus.Debugln("stream fin", sid, s.streams)
			case cmdWaste:
				if hdr.Length() > 0 {
					buffer := buf.Get(int(hdr.Length()))
					if _, err := io.ReadFull(s.conn, buffer); err != nil {
						buf.Put(buffer)
						return err
					}
					buf.Put(buffer)
				}
			case cmdSettings:
				if hdr.Length() > 0 {
					buffer := buf.Get(int(hdr.Length()))
					if _, err := io.ReadFull(s.conn, buffer); err != nil {
						buf.Put(buffer)
						return err
					}
					if !s.isClient {
						receivedSettingsFromClient = true
						m := util.StringMapFromBytes(buffer)
						paddingF := s.padding.Load()
						if m["padding-md5"] != paddingF.Md5 {
							// logrus.Debugln("remote md5 is", m["padding-md5"])
							f := newFrame(cmdUpdatePaddingScheme, 0)
							f.data = paddingF.RawScheme
							_, err = s.writeControlFrame(f)
							if err != nil {
								buf.Put(buffer)
								return err
							}
						}
						// check client's version
						if v, err := strconv.Atoi(m["v"]); err == nil && v >= 2 {
							s.peerVersion.Store(uint32(v))
							// send cmdServerSettings
							f := newFrame(cmdServerSettings, 0)
							f.data = util.StringMap{
								"v": "2",
							}.ToBytes()
							_, err = s.writeControlFrame(f)
							if err != nil {
								buf.Put(buffer)
								return err
							}
						}
					}
					buf.Put(buffer)
				}
			case cmdAlert:
				if hdr.Length() > 0 {
					buffer := buf.Get(int(hdr.Length()))
					if _, err := io.ReadFull(s.conn, buffer); err != nil {
						buf.Put(buffer)
						return err
					}
					if s.isClient {
						logrus.Errorln("[Alert from server]", string(buffer))
					}
					buf.Put(buffer)
					return nil
				}
			case cmdUpdatePaddingScheme:
				if hdr.Length() > 0 {
					// `rawScheme` Do not use buffer to prevent subsequent misuse
					rawScheme := make([]byte, int(hdr.Length()))
					if _, err := io.ReadFull(s.conn, rawScheme); err != nil {
						return err
					}
					if s.isClient && !clientDebugPaddingScheme {
						if padding.UpdatePaddingFactory(s.padding, rawScheme) {
							logrus.Infof("[Update padding succeed] %x\n", md5.Sum(rawScheme))
						} else {
							logrus.Warnf("[Update padding failed] %x\n", md5.Sum(rawScheme))
						}
					}
				}
			case cmdHeartRequest:
				if _, err := s.writeControlFrame(newFrame(cmdHeartResponse, sid)); err != nil {
					return err
				}
			case cmdHeartResponse:
				s.heartLock.Lock()
				if s.heartWaitCh != nil && (sid == s.heartWaitID || sid == 0) {
					close(s.heartWaitCh)
					s.heartWaitCh = nil
				}
				s.heartLock.Unlock()
			case cmdServerSettings:
				if hdr.Length() > 0 {
					buffer := buf.Get(int(hdr.Length()))
					if _, err := io.ReadFull(s.conn, buffer); err != nil {
						buf.Put(buffer)
						return err
					}
					if s.isClient {
						// check server's version
						m := util.StringMapFromBytes(buffer)
						if v, err := strconv.Atoi(m["v"]); err == nil && v > 0 {
							s.peerVersion.Store(uint32(v))
						}
					}
					buf.Put(buffer)
				}
			default:
				// I don't know what command it is (can't have data)
			}
		} else {
			return err
		}
	}
}

func (s *Session) canPing() bool {
	return !s.IsClosed() && s.peerVersion.Load() >= 2 && s.streamId.Load() > 0
}

func (s *Session) Ping(timeout time.Duration) error {
	if !s.canPing() {
		return nil
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}

	seq := s.heartSeq.Add(1)
	ch := make(chan struct{})
	s.heartLock.Lock()
	if s.heartWaitCh != nil {
		s.heartLock.Unlock()
		return nil
	}
	s.heartWaitID = seq
	s.heartWaitCh = ch
	s.heartLock.Unlock()

	defer func() {
		s.heartLock.Lock()
		if s.heartWaitCh == ch {
			s.heartWaitCh = nil
		}
		s.heartLock.Unlock()
	}()

	if _, err := s.writeControlFrame(newFrame(cmdHeartRequest, seq)); err != nil {
		return err
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-ch:
		return nil
	case <-s.die:
		return io.ErrClosedPipe
	case <-timer.C:
		_ = s.Close()
		return os.ErrDeadlineExceeded
	}
}

func (s *Session) streamClosed(sid uint32) error {
	if s.IsClosed() {
		return io.ErrClosedPipe
	}
	_, err := s.writeControlFrame(newFrame(cmdFIN, sid))
	s.streamLock.Lock()
	delete(s.streams, sid)
	s.streamLock.Unlock()
	if s.draining.Load() {
		s.closeIfDrained()
	}
	return err
}

func (s *Session) writeDataFrame(sid uint32, data []byte) (int, error) {
	written := 0
	for len(data) > 0 {
		dataLen := min(len(data), maxFrameDataLen)
		if err := s.writePayloadFrame(sid, data[:dataLen]); err != nil {
			return written, err
		}
		written += dataLen
		data = data[dataLen:]
	}

	return written, nil
}

func (s *Session) writePayloadFrame(sid uint32, data []byte) error {
	frameLen := len(data) + headerOverHeadSize
	buffer := buf.Get(frameLen)
	pooled := len(buffer) == frameLen
	if !pooled {
		buffer = make([]byte, frameLen)
	}
	encodeFrameInto(buffer, cmdPSH, sid, data)
	_, err := s.writeConn(buffer)
	if pooled {
		_ = buf.Put(buffer)
	}
	if err != nil {
		_ = s.Close()
	}
	return err
}

func (s *Session) writeEncodedPayloadFrame(data []byte) error {
	_, err := s.writeConn(data)
	if err != nil {
		_ = s.Close()
	}
	return err
}

func (s *Session) writeSynWithData(sid uint32, data []byte) error {
	totalLen := headerOverHeadSize + headerOverHeadSize + len(data)
	buffer, pooled := borrowBuffer(totalLen)
	encodeFrameInto(buffer[:headerOverHeadSize], cmdSYN, sid, nil)
	encodeFrameInto(buffer[headerOverHeadSize:], cmdPSH, sid, data)
	_, err := s.writeConnWithDeadlineAndFlush(buffer, time.Now().Add(time.Second*5), true)
	if pooled {
		_ = buf.Put(buffer)
	}
	if err != nil {
		_ = s.Close()
		return err
	}
	return nil
}

func (s *Session) writeControlFrame(frame frame) (int, error) {
	dataLen := len(frame.data)
	if dataLen > maxFrameDataLen {
		return 0, fmt.Errorf("frame data too large: %d", dataLen)
	}
	buffer, pooled := borrowBuffer(dataLen + headerOverHeadSize)
	encodeFrameInto(buffer, frame.cmd, frame.sid, frame.data)
	_, err := s.writeConnWithDeadline(buffer, time.Now().Add(time.Second*5))
	if pooled {
		_ = buf.Put(buffer)
	}
	if err != nil {
		s.Close()
		return 0, err
	}

	return dataLen, nil
}

func (s *Session) writeConn(b []byte) (n int, err error) {
	return s.writeConnWithDeadline(b, time.Time{})
}

func (s *Session) writeConnWithDeadline(b []byte, deadline time.Time) (n int, err error) {
	return s.writeConnWithDeadlineAndFlush(b, deadline, false)
}

func (s *Session) writeConnWithDeadlineAndFlush(b []byte, deadline time.Time, flushBuffer bool) (n int, err error) {
	s.connLock.Lock()
	defer s.connLock.Unlock()
	if flushBuffer {
		s.buffering = false
	}
	if !deadline.IsZero() {
		if err = s.conn.SetWriteDeadline(deadline); err != nil {
			return 0, err
		}
		defer s.conn.SetWriteDeadline(time.Time{})
	}

	if s.buffering {
		s.buffer = append(s.buffer, b...)
		return len(b), nil
	} else if len(s.buffer) > 0 {
		s.buffer = append(s.buffer, b...)
		b = s.buffer
		s.buffer = nil
	}

	// calulate & send padding
	if s.sendPadding {
		pkt := s.pktCounter.Add(1)
		paddingF := s.padding.Load()
		if pkt < paddingF.Stop {
			pktSizes := paddingF.GenerateRecordPayloadSizesWithRNGInto(pkt, &s.paddingRNG, s.paddingBuf[:])
			for _, l := range pktSizes {
				remainPayloadLen := len(b)
				if l == padding.CheckMark {
					if remainPayloadLen == 0 {
						break
					} else {
						continue
					}
				}
				// logrus.Debugln(pkt, "write", l, "len", remainPayloadLen, "remain", remainPayloadLen-l)
				if remainPayloadLen > l { // this packet is all payload
					_, err = s.conn.Write(b[:l])
					if err != nil {
						return 0, err
					}
					n += l
					b = b[l:]
				} else if remainPayloadLen > 0 { // this packet contains padding and the last part of payload
					paddingLen := l - remainPayloadLen - headerOverHeadSize
					if paddingLen > 0 {
						combined, pooled := borrowBuffer(remainPayloadLen + headerOverHeadSize + paddingLen)
						copy(combined, b)
						paddingHeader := combined[remainPayloadLen:]
						paddingHeader[0] = cmdWaste
						binary.BigEndian.PutUint32(paddingHeader[1:5], 0)
						binary.BigEndian.PutUint16(paddingHeader[5:7], uint16(paddingLen))
						_, err = s.conn.Write(combined)
						if pooled {
							_ = buf.Put(combined)
						}
						if err != nil {
							return 0, err
						}
						n += remainPayloadLen
						b = nil
						continue
					}
					_, err = s.conn.Write(b)
					if err != nil {
						return 0, err
					}
					n += remainPayloadLen
					b = nil
				} else { // this packet is all padding
					padding, pooled := borrowBuffer(headerOverHeadSize + l)
					padding[0] = cmdWaste
					binary.BigEndian.PutUint32(padding[1:5], 0)
					binary.BigEndian.PutUint16(padding[5:7], uint16(l))
					_, err = s.conn.Write(padding)
					if pooled {
						_ = buf.Put(padding)
					}
					if err != nil {
						return 0, err
					}
					b = nil
				}
			}
			// maybe still remain payload to write
			if len(b) == 0 {
				return
			} else {
				n2, err := s.conn.Write(b)
				return n + n2, err
			}
		} else {
			s.sendPadding = false
		}
	}

	return s.conn.Write(b)
}

func borrowBuffer(size int) ([]byte, bool) {
	buffer := buf.Get(size)
	if len(buffer) == size {
		return buffer, true
	}
	return make([]byte, size), false
}
