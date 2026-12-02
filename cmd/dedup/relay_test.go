package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// origin records request bodies and streams two SSE events per request.
type origin struct {
	mu     sync.Mutex
	bodies [][]byte
	hdrs   []http.Header
	hosts  []string
}

func (o *origin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	o.mu.Lock()
	o.bodies = append(o.bodies, body)
	o.hdrs = append(o.hdrs, r.Header.Clone())
	o.hosts = append(o.hosts, r.Host)
	o.mu.Unlock()
	if r.URL.Path == "/hints" {
		w.Header().Set("Link", "</app.css>; rel=preload")
		w.WriteHeader(http.StatusEarlyHints)
	}
	if r.URL.Path == "/ws" && r.Header.Get("Upgrade") == "websocket" {
		// Switch protocols, then echo one line.
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		rw.Flush()
		if line, err := rw.ReadString('\n'); err == nil {
			rw.WriteString("echo " + line)
			rw.Flush()
		}
		return
	}
	if r.URL.Path == "/hang" {
		// Answers only after the client has given up.
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
		return
	}
	if r.URL.Path == "/stream" {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: first\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(300 * time.Millisecond)
		fmt.Fprint(w, "data: second\n\n")
		return
	}
	fmt.Fprintf(w, "ok %d", len(body))
}

func (o *origin) last() []byte {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.bodies[len(o.bodies)-1]
}

func mustURL(t *testing.T, s string) *url.URL {
	t.Helper()
	u, err := url.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func direct(t *testing.T, s string) route {
	t.Helper()
	return route{url: mustURL(t, s)}
}

type chain struct {
	origin  *origin
	enc     *encoder
	dec     *decoder
	encSrv  *httptest.Server
	decSrv  *httptest.Server
	origSrv *httptest.Server
}

func newChain(t *testing.T, decoderCache int64) *chain {
	t.Helper()
	c := &chain{origin: &origin{}}
	c.origSrv = httptest.NewServer(c.origin)
	c.dec = newDecoder(direct(t, c.origSrv.URL), decoderCache, 64<<20)
	c.decSrv = httptest.NewServer(c.dec)
	c.enc = newEncoder(direct(t, c.decSrv.URL), decoderCache*9/10, 64<<20)
	c.encSrv = httptest.NewServer(c.enc)
	t.Cleanup(func() { c.encSrv.Close(); c.decSrv.Close(); c.origSrv.Close() })
	// The encoder frames only after a decoder has answered once.
	c.get(t, "/health")
	return c
}

func (c *chain) get(t *testing.T, path string) {
	t.Helper()
	resp, err := http.Get(c.encSrv.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.Header.Get(hdrEpoch) != "" {
		t.Fatal("decoder epoch leaked to the client")
	}
}

func (c *chain) post(t *testing.T, body []byte) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, c.encSrv.URL+"/v1/responses", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Forwarded-For", "203.0.113.7")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(got) != fmt.Sprintf("ok %d", len(body)) {
		t.Fatalf("status %d body %q", resp.StatusCode, got)
	}
	if !bytes.Equal(c.origin.last(), body) {
		t.Fatalf("origin got %d bytes, want %d identical", len(c.origin.last()), len(body))
	}
}

func image(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return "data:image/png;base64," + base64.StdEncoding.EncodeToString(b)
}

// conversation mimics an agent resending its full history every turn.
func conversation(turns int, images []string) []byte {
	var sb strings.Builder
	sb.WriteString(`{"model":"gpt-5","input":[`)
	for i := 0; i < turns; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, `{"role":"user","content":[{"type":"input_text","text":"turn %d please look at this"},{"type":"input_image","image_url":%q}]}`, i, images[i])
	}
	sb.WriteString(`]}`)
	return []byte(sb.String())
}

func TestRepeatedHistoryIsSentOnce(t *testing.T) {
	c := newChain(t, 64<<20)
	images := []string{image(300 << 10), image(300 << 10), image(300 << 10), image(300 << 10)}
	var total int
	for turn := 1; turn <= 4; turn++ {
		body := conversation(turn, images)
		total += len(body)
		c.post(t, body)
	}
	s := c.enc.snapshot()
	sent := s["sent_bytes"].(int64)
	if ratio := float64(total) / float64(sent); ratio < 2.2 {
		t.Fatalf("ratio %.2f too low (sent %d of %d)", ratio, sent, total)
	}
	if s["retries"].(int64) != 0 {
		t.Fatalf("unexpected retries: %v", s)
	}
	if got := c.origin.hdrs[len(c.origin.hdrs)-1].Get("X-Forwarded-For"); got != "203.0.113.7" {
		t.Fatalf("X-Forwarded-For %q, want the client's", got)
	}
	for _, h := range []string{hdrFrame, hdrLen, hdrEpoch} {
		if c.origin.hdrs[len(c.origin.hdrs)-1].Get(h) != "" {
			t.Fatalf("%s leaked to origin", h)
		}
	}
}

func TestEvictedChunksFallBackToPlain(t *testing.T) {
	// Decoder cache far smaller than the encoder believes: references miss.
	c := newChain(t, 64<<20)
	c.dec.cache = newLRU(256 << 10)
	images := []string{image(400 << 10), image(400 << 10)}
	c.post(t, conversation(1, images))
	c.post(t, conversation(2, images))
	if c.enc.snapshot()["retries"].(int64) == 0 {
		t.Fatal("expected a plain resend after a miss")
	}
	c.post(t, conversation(2, images))
}

func TestDecoderRestartResetsIndex(t *testing.T) {
	c := newChain(t, 64<<20)
	images := []string{image(300 << 10), image(300 << 10)}
	c.post(t, conversation(1, images))
	// Swap in a fresh decoder (new epoch, empty cache) behind the same URL.
	fresh := newDecoder(direct(t, c.origSrv.URL), 64<<20, 64<<20)
	c.decSrv.Config.Handler = fresh
	c.post(t, conversation(2, images))
	if resets := c.enc.snapshot()["resets"].(int64); resets != 1 {
		t.Fatalf("encoder resets = %d, want 1 after single decoder restart", resets)
	}
	c.post(t, conversation(2, images))
	if fresh.snapshot()["framed"].(int64) == 0 {
		t.Fatal("fresh decoder never received a frame")
	}
}

func TestNoDecoderMeansNoFrames(t *testing.T) {
	o := &origin{}
	srv := httptest.NewServer(o)
	defer srv.Close()
	enc := newEncoder(direct(t, srv.URL), 64<<20, 64<<20)
	encSrv := httptest.NewServer(enc)
	defer encSrv.Close()
	body := conversation(2, []string{image(200 << 10), image(200 << 10)})
	for i := 0; i < 2; i++ {
		resp, err := http.Post(encSrv.URL+"/v1/responses", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if !bytes.Equal(o.last(), body) {
			t.Fatal("origin without decoder must see the plain body")
		}
	}
}

func TestStreamingIsNotBuffered(t *testing.T) {
	c := newChain(t, 64<<20)
	body := conversation(1, []string{image(100 << 10)})
	start := time.Now()
	resp, err := http.Post(c.encSrv.URL+"/stream", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	line, _ := bufio.NewReader(resp.Body).ReadString('\n')
	if line != "data: first\n" || time.Since(start) > 250*time.Millisecond {
		t.Fatalf("first event %q after %v", line, time.Since(start))
	}
}

func TestChunkingIsShiftResistant(t *testing.T) {
	data := []byte(image(1 << 20))
	before := map[digest]bool{}
	for _, p := range chunks(data) {
		before[sha(p)] = true
	}
	shifted := append([]byte("some new prefix text "), data...)
	var reused, total int
	for _, p := range chunks(shifted) {
		total += len(p)
		if before[sha(p)] {
			reused += len(p)
		}
	}
	if float64(reused)/float64(total) < 0.95 {
		t.Fatalf("only %d of %d bytes reused after a prefix insert", reused, total)
	}
}

func TestDecoderErrorsKeepFraming(t *testing.T) {
	c := newChain(t, 64<<20)
	// A malformed framed request answered 400 by the decoder still carries the epoch.
	req, _ := http.NewRequest(http.MethodPost, c.decSrv.URL+"/v1/responses", strings.NewReader("junk"))
	req.Header.Set(hdrFrame, "1")
	req.Header.Set(hdrLen, "4")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || resp.Header.Get(hdrEpoch) == "" {
		t.Fatalf("decoder rejection: status %d epoch %q", resp.StatusCode, resp.Header.Get(hdrEpoch))
	}
	images := []string{image(200 << 10), image(200 << 10)}
	c.post(t, conversation(1, images))
	c.post(t, conversation(2, images))
	if c.enc.snapshot()["framed"].(int64) != 2 {
		t.Fatalf("framing stopped: %v", c.enc.snapshot())
	}
}

func TestEpochSurvivesAnOddUnmarkedResponse(t *testing.T) {
	c := newChain(t, 64<<20)
	resp := &http.Response{StatusCode: 502, Header: http.Header{}, Request: httptest.NewRequest("GET", "/x", nil)}
	c.enc.proxy.ModifyResponse(resp)
	if c.enc.epoch.Load().(string) == "" {
		t.Fatal("one unmarked response must not pause framing")
	}
	for i := 0; i < unmarkedLimit; i++ {
		c.enc.proxy.ModifyResponse(resp)
	}
	if c.enc.epoch.Load().(string) != "" {
		t.Fatal("a run of unmarked responses must pause framing")
	}
	c.get(t, "/health")
	if c.enc.epoch.Load().(string) == "" || c.enc.snapshot()["resets"].(int64) != 0 {
		t.Fatalf("same decoder came back: want framing resumed without reset, got %v", c.enc.snapshot())
	}
}

// strictOrigin rejects anything that is not JSON, like Sub2API does with a frame.
type strictOrigin struct{ origin }

func (o *strictOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	o.mu.Lock()
	o.bodies = append(o.bodies, body)
	o.mu.Unlock()
	if bytes.HasPrefix(body, []byte(frameMagic)) {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	fmt.Fprintf(w, "ok %d", len(body))
}

func TestFrameMisdeliveredToOriginIsResentPlain(t *testing.T) {
	o := &strictOrigin{}
	srv := httptest.NewServer(o)
	defer srv.Close()
	enc := newEncoder(direct(t, srv.URL), 64<<20, 64<<20)
	enc.learnEpoch("stale-decoder") // believes a decoder is in the path
	encSrv := httptest.NewServer(enc)
	defer encSrv.Close()
	body := conversation(1, []string{image(200 << 10)})
	resp, err := http.Post(encSrv.URL+"/v1/responses", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(got) != fmt.Sprintf("ok %d", len(body)) {
		t.Fatalf("client saw %d %q", resp.StatusCode, got)
	}
	if !bytes.Equal(o.last(), body) {
		t.Fatal("origin did not receive the original body on the resend")
	}
	s := enc.snapshot()
	if s["misdelivered"].(int64) != 1 || s["epoch"].(string) != "" {
		t.Fatalf("want one misdelivery and framing paused, got %v", s)
	}
	// Paused: the next request goes plain without a round trip of garbage.
	before := len(o.bodies)
	resp, _ = http.Post(encSrv.URL+"/v1/responses", "application/json", bytes.NewReader(body))
	resp.Body.Close()
	if len(o.bodies) != before+1 || !bytes.Equal(o.last(), body) {
		t.Fatal("paused encoder must send exactly one plain request")
	}
}

func TestFrameAcceptedByOriginIsNotResent(t *testing.T) {
	o := &origin{} // accepts anything with 200
	srv := httptest.NewServer(o)
	defer srv.Close()
	enc := newEncoder(direct(t, srv.URL), 64<<20, 64<<20)
	enc.learnEpoch("stale-decoder")
	encSrv := httptest.NewServer(enc)
	defer encSrv.Close()
	body := conversation(1, []string{image(200 << 10)})
	resp, err := http.Post(encSrv.URL+"/v1/responses", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(o.bodies) != 1 {
		t.Fatalf("a 2xx must not be retried (would run twice); origin saw %d requests", len(o.bodies))
	}
	if enc.snapshot()["epoch"].(string) != "" {
		t.Fatal("framing must pause after an unmarked answer to a frame")
	}
}

// Relaying an upstream 1xx clears the decoder's response headers; the epoch
// must still reach the encoder or framing pauses.
func TestInterimResponsesKeepFraming(t *testing.T) {
	c := newChain(t, 64<<20)
	body := conversation(1, []string{image(200 << 10)})
	for i := 0; i < 2; i++ {
		req, _ := http.NewRequest(http.MethodPost, c.encSrv.URL+"/hints", bytes.NewReader(body))
		req.Header.Set("Expect", "100-continue")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || !bytes.Equal(c.origin.last(), body) {
			t.Fatalf("status %d, origin got %d of %d bytes", resp.StatusCode, len(c.origin.last()), len(body))
		}
	}
	if s := c.enc.snapshot(); s["framed"].(int64) != 2 || s["misdelivered"].(int64) != 0 || s["epoch"].(string) == "" {
		t.Fatalf("framing disturbed by a 1xx: %v", s)
	}
	if got := c.origin.hdrs[len(c.origin.hdrs)-1].Get("Expect"); got != "" {
		t.Fatalf("Expect %q forwarded to the origin", got)
	}
}

// socks5 is a no-auth SOCKS5 CONNECT proxy for IPv4 targets, standing in for
// an anytls client.
func socksProxy(t *testing.T) (*url.URL, *atomic.Int64) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	tunnels := new(atomic.Int64)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				var b [256]byte
				if _, err := io.ReadFull(c, b[:2]); err != nil {
					return
				}
				if _, err := io.ReadFull(c, b[:b[1]]); err != nil {
					return
				}
				c.Write([]byte{5, 0})
				if _, err := io.ReadFull(c, b[:10]); err != nil || b[1] != 1 || b[3] != 1 {
					return
				}
				up, err := net.Dial("tcp", fmt.Sprintf("%d.%d.%d.%d:%d", b[4], b[5], b[6], b[7], int(b[8])<<8|int(b[9])))
				if err != nil {
					return
				}
				defer up.Close()
				tunnels.Add(1)
				c.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0})
				go io.Copy(up, c)
				io.Copy(c, up)
			}()
		}
	}()
	return &url.URL{Scheme: "socks5", Host: ln.Addr().String()}, tunnels
}

// The LAN encoder reaches a decoder on a VPS through an anytls client, and the
// decoder calls a public HTTPS API under that API's own name.
func TestEncoderViaProxyToPublicOrigin(t *testing.T) {
	c := &chain{origin: &origin{}}
	c.origSrv = httptest.NewServer(c.origin)
	c.dec = newDecoder(route{url: mustURL(t, c.origSrv.URL), upstreamHost: true}, 64<<20, 64<<20)
	c.decSrv = httptest.NewServer(c.dec)
	via, tunnels := socksProxy(t)
	c.enc = newEncoder(route{url: mustURL(t, c.decSrv.URL), via: via}, 60<<20, 64<<20)
	c.encSrv = httptest.NewServer(c.enc)
	t.Cleanup(func() { c.encSrv.Close(); c.decSrv.Close(); c.origSrv.Close() })
	c.get(t, "/health")

	images := []string{image(300 << 10), image(300 << 10), image(300 << 10)}
	for turn := 1; turn <= 3; turn++ {
		c.post(t, conversation(turn, images))
	}
	if tunnels.Load() == 0 {
		t.Fatal("encoder did not use -via")
	}
	if got := c.dec.snapshot()["framed"].(int64); got != 3 {
		t.Fatalf("decoder rebuilt %d frames, want 3", got)
	}
	want := mustURL(t, c.origSrv.URL).Host
	for _, h := range c.origin.hosts {
		if h != want {
			t.Fatalf("origin saw Host %q, want %q", h, want)
		}
	}
}

// A frame lost on the way to the decoder must not leave its chunks in the
// index, or the next turn names them and pays for a plain resend.
func TestLostFrameCostsNoResend(t *testing.T) {
	c := newChain(t, 64<<20)
	var lose atomic.Bool
	lose.Store(true)
	c.decSrv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !lose.Load() {
			c.dec.ServeHTTP(w, r)
			return
		}
		io.Copy(io.Discard, r.Body)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	})
	images := []string{image(300 << 10), image(300 << 10)}
	resp, err := http.Post(c.encSrv.URL+"/v1/responses", "application/json", bytes.NewReader(conversation(1, images)))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("lost frame answered %d, want 502", resp.StatusCode)
	}
	if entries, _ := c.enc.known.stats(); entries != 0 {
		t.Fatalf("index kept %d chunks of the lost frame", entries)
	}
	lose.Store(false)
	c.get(t, "/health")
	c.post(t, conversation(2, images))
	if retries := c.enc.snapshot()["retries"].(int64); retries != 0 {
		t.Fatalf("encoder resent %d times after a lost frame", retries)
	}
}

// An answered frame's chunks are held: the next turn refers to them.
func TestAnsweredFramesAreReferenced(t *testing.T) {
	c := newChain(t, 64<<20)
	images := []string{image(300 << 10), image(300 << 10)}
	c.post(t, conversation(1, images))
	c.post(t, conversation(2, images))
	s := c.enc.snapshot()
	if s["retries"].(int64) != 0 || s["ref_bytes"].(int64) < 300<<10 {
		t.Fatalf("second turn did not reference the first: %v", s)
	}
}

// Single-chunk eviction triggers 409; the encoder reframes once sending only
// the evicted chunk as a literal (a small X-Edge-Dedup: 1 frame, not a full
// plain body) and settles the new literal so the next turn hits 100% cache.
func TestEvictedSingleChunkReframesSmall(t *testing.T) {
	c := newChain(t, 64<<20)
	body := conversation(2, []string{image(300 << 10), image(300 << 10)})
	c.post(t, body)

	// Evict exactly one chunk from the decoder cache.
	pieces := chunks(body)
	if len(pieces) < 4 {
		t.Fatalf("expected many chunks, got %d", len(pieces))
	}
	evicted := sha16(pieces[len(pieces)/2])
	c.dec.cache.remove(evicted)

	type decReq struct {
		framed bool
		cl     int64
	}
	var mu sync.Mutex
	var seen []decReq
	c.decSrv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, decReq{framed: r.Header.Get(hdrFrame) == "1", cl: r.ContentLength})
		mu.Unlock()
		c.dec.ServeHTTP(w, r)
	})

	c.post(t, body)

	mu.Lock()
	got := append([]decReq(nil), seen...)
	seen = nil
	mu.Unlock()

	if len(got) != 2 {
		t.Fatalf("decoder saw %d requests, want 2 (409 + reframe): %+v", len(got), got)
	}
	if !got[0].framed || !got[1].framed {
		t.Fatalf("both attempts must be framed (X-Edge-Dedup: 1), got %+v", got)
	}
	if got[1].cl >= int64(len(body))/4 {
		t.Fatalf("reframed body was %d bytes (full body %d); expected only the missing chunk", got[1].cl, len(body))
	}
	s := c.enc.snapshot()
	if s["retries"].(int64) != 1 || s["framed"].(int64) != 2 || s["original_bytes"].(int64) != 2*int64(len(body)) {
		t.Fatalf("unexpected stats after single-chunk reframe: %v", s)
	}

	// Next request with the same body must hit 100% cache without any retry,
	// proving the reframed literal was settled as held (not stuck pending).
	c.post(t, body)
	mu.Lock()
	got3 := append([]decReq(nil), seen...)
	mu.Unlock()
	if len(got3) != 1 || !got3[0].framed || got3[0].cl >= int64(len(body))/10 {
		t.Fatalf("third request should be a single tiny frame, got %+v", got3)
	}
	if c.enc.snapshot()["retries"].(int64) != 1 {
		t.Fatalf("third request triggered unexpected retry: %v", c.enc.snapshot())
	}
}

// After a decoder restart (hdrReset), the encoder reframes into the fresh
// decoder's cache immediately so the very next request hits 100% cache.
func TestDecoderRestartReframeWarmsNewCache(t *testing.T) {
	c := newChain(t, 64<<20)
	images := []string{image(300 << 10), image(300 << 10)}
	c.post(t, conversation(1, images))

	fresh := newDecoder(direct(t, c.origSrv.URL), 64<<20, 64<<20)
	type decReq struct {
		framed bool
		cl     int64
	}
	var mu sync.Mutex
	var seen []decReq
	c.decSrv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, decReq{framed: r.Header.Get(hdrFrame) == "1", cl: r.ContentLength})
		mu.Unlock()
		fresh.ServeHTTP(w, r)
	})

	body2 := conversation(2, images)
	c.post(t, body2)

	mu.Lock()
	afterRestart := append([]decReq(nil), seen...)
	seen = nil
	mu.Unlock()

	if len(afterRestart) != 2 || !afterRestart[0].framed || !afterRestart[1].framed {
		t.Fatalf("want 2 framed attempts on restart (409 reset + reframe), got %+v", afterRestart)
	}
	if fresh.snapshot()["framed"].(int64) != 1 || fresh.snapshot()["plain"].(int64) != 0 {
		t.Fatalf("fresh decoder should have accepted the reframed request: %v", fresh.snapshot())
	}

	// Next turn with the same content hits the newly warmed cache immediately.
	retriesBefore := c.enc.snapshot()["retries"].(int64)
	c.post(t, body2)
	mu.Lock()
	nextSeen := append([]decReq(nil), seen...)
	mu.Unlock()
	if len(nextSeen) != 1 || !nextSeen[0].framed || nextSeen[0].cl >= int64(len(body2))/10 {
		t.Fatalf("request after restart reframe should be 1 tiny frame, got %+v", nextSeen)
	}
	if c.enc.snapshot()["retries"].(int64) != retriesBefore {
		t.Fatalf("unexpected retry after warmed cache: %v", c.enc.snapshot())
	}
}

// If the reframed attempt still receives 409, the encoder falls back to plain
// once instead of looping.
func TestSecondConflictFallsBackToPlain(t *testing.T) {
	c := newChain(t, 64<<20)
	body := conversation(1, []string{image(200 << 10)})
	c.post(t, body)

	var attempts atomic.Int64
	var lastWasPlain atomic.Bool
	c.decSrv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if r.Header.Get(hdrFrame) == "1" && n <= 2 {
			io.Copy(io.Discard, r.Body)
			w.Header().Set(hdrEpoch, c.dec.epoch)
			w.Header().Set(hdrMissing, "1")
			w.WriteHeader(http.StatusConflict)
			var bogus digest
			bogus[0] = byte(n)
			w.Write(bogus[:])
			return
		}
		lastWasPlain.Store(r.Header.Get(hdrFrame) != "1")
		c.dec.ServeHTTP(w, r)
	})

	c.post(t, body)
	if attempts.Load() != 3 || !lastWasPlain.Load() {
		t.Fatalf("attempts=%d lastWasPlain=%v, want 3 attempts ending with plain fallback", attempts.Load(), lastWasPlain.Load())
	}
}

func TestPlainReasonBreakdownAndBytes(t *testing.T) {
	o := &origin{}
	origSrv := httptest.NewServer(o)
	defer origSrv.Close()
	dec := newDecoder(direct(t, origSrv.URL), 64<<20, 64<<20)
	decSrv := httptest.NewServer(dec)
	defer decSrv.Close()
	enc := newEncoder(direct(t, decSrv.URL), 32<<20, 16<<10) // 16 KiB maxBody
	encSrv := httptest.NewServer(enc)
	defer encSrv.Close()

	doReq := func(req *http.Request) {
		t.Helper()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("%s %s: status %d", req.Method, req.URL.Path, resp.StatusCode)
		}
	}

	// 1. unhealthy (before epoch learned): POST with body
	unhealthyBody := bytes.Repeat([]byte("u"), 3000)
	req, _ := http.NewRequest(http.MethodPost, encSrv.URL+"/unhealthy", bytes.NewReader(unhealthyBody))
	req.Host = "a.example"
	doReq(req)
	// Decoder answered with hdrEpoch, so encoder is now healthy.
	if !enc.healthy() {
		t.Fatal("encoder should now be healthy")
	}
	enc.zstdOK.Store(true)

	// 2. method (GET)
	req, _ = http.NewRequest(http.MethodGet, encSrv.URL+"/v1/models", nil)
	req.Host = "a.example"
	doReq(req)

	// 3. small (POST <= minChunk)
	smallBody := []byte(`{"small":1}`)
	req, _ = http.NewRequest(http.MethodPost, encSrv.URL+"/small", bytes.NewReader(smallBody))
	req.Host = "a.example"
	doReq(req)

	// 4. chunked (ContentLength == -1)
	chunkedBody := bytes.Repeat([]byte("c"), 5000)
	req, _ = http.NewRequest(http.MethodPost, encSrv.URL+"/chunked", io.NopCloser(bytes.NewReader(chunkedBody)))
	req.ContentLength = -1
	req.Host = "a.example"
	doReq(req)

	// 5. coding (Content-Encoding: gzip)
	codingBody := bytes.Repeat([]byte("g"), 4000)
	req, _ = http.NewRequest(http.MethodPost, encSrv.URL+"/coding", bytes.NewReader(codingBody))
	req.Header.Set("Content-Encoding", "gzip")
	req.Host = "a.example"
	doReq(req)

	// 6. too_large (> 16 KiB maxBody)
	largeBody := bytes.Repeat([]byte("L"), 20<<10)
	req, _ = http.NewRequest(http.MethodPost, encSrv.URL+"/large", bytes.NewReader(largeBody))
	req.Host = "a.example"
	doReq(req)

	// 7. zstd_fail (invalid zstd bytes)
	badZstd := bytes.Repeat([]byte("not-zstd"), 500)
	req, _ = http.NewRequest(http.MethodPost, encSrv.URL+"/badzstd", bytes.NewReader(badZstd))
	req.Header.Set("Content-Encoding", "zstd")
	req.Host = "a.example"
	doReq(req)

	// 8. busy (inflight limit 1)
	enc.inflight = &budget{limit: 1}
	busyBody := bytes.Repeat([]byte("b"), 4096)
	req, _ = http.NewRequest(http.MethodPost, encSrv.URL+"/busy", bytes.NewReader(busyBody))
	req.Host = "a.example"
	doReq(req)
	enc.inflight = &budget{}

	// 9. upgrade (WebSocket GET)
	conn, err := net.Dial("tcp", encSrv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	fmt.Fprint(conn, "GET /ws HTTP/1.1\r\nHost: a.example\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("ws upgrade: resp=%v err=%v", resp, err)
	}
	conn.Close()

	s := enc.snapshot()
	reasons := s["plain_reasons"].(map[string]int64)
	for _, want := range []string{"unhealthy", "method", "small", "chunked", "coding", "too_large", "zstd_fail", "busy", "upgrade"} {
		if reasons[want] != 1 {
			t.Fatalf("plain_reasons[%q] = %d, want 1 (all: %v)", want, reasons[want], reasons)
		}
	}
	if got := s["plain_chunked_bytes"].(int64); got != int64(len(chunkedBody)) {
		t.Fatalf("plain_chunked_bytes = %d, want %d", got, len(chunkedBody))
	}
	if got := s["plain_coding_bytes"].(int64); got != int64(len(codingBody)) {
		t.Fatalf("plain_coding_bytes = %d, want %d", got, len(codingBody))
	}
	if got := s["plain_too_large_bytes"].(int64); got != int64(len(largeBody)) {
		t.Fatalf("plain_too_large_bytes = %d, want %d", got, len(largeBody))
	}
	wantPlainBytes := int64(len(unhealthyBody) + len(smallBody) + len(chunkedBody) + len(codingBody) + len(largeBody) + len(badZstd) + len(busyBody))
	if got := s["plain_bytes"].(int64); got != wantPlainBytes {
		t.Fatalf("plain_bytes = %d, want %d", got, wantPlainBytes)
	}
	if ds := dec.snapshot(); ds["plain_bytes"].(int64) != wantPlainBytes {
		t.Fatalf("decoder plain_bytes = %d, want %d", ds["plain_bytes"].(int64), wantPlainBytes)
	}
}

func TestByHostStatsBoundedAndNormalized(t *testing.T) {
	c := newChain(t, 64<<20)
	// Host normalization: uppercase, port, trailing dot all map to "api.example.com".
	body := conversation(1, []string{image(100 << 10)})
	for _, h := range []string{"API.Example.COM:443", "api.example.com.", "api.example.com"} {
		req, _ := http.NewRequest(http.MethodPost, c.encSrv.URL+"/v1/responses", bytes.NewReader(body))
		req.Host = h
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	encByHost := c.enc.snapshot()["by_host"].(map[string]map[string]int64)
	if got := encByHost["api.example.com"]["framed"]; got != 3 {
		t.Fatalf("encoder api.example.com framed = %d, want 3 (by_host=%v)", got, encByHost)
	}
	if encByHost["api.example.com"]["ref_bytes"] == 0 || encByHost["api.example.com"]["original_bytes"] != 3*int64(len(body)) {
		t.Fatalf("encoder api.example.com counters wrong: %v", encByHost["api.example.com"])
	}
	decByHost := c.dec.snapshot()["by_host"].(map[string]map[string]int64)
	if got := decByHost["api.example.com"]["framed"]; got != 3 {
		t.Fatalf("decoder api.example.com framed = %d, want 3 (by_host=%v)", got, decByHost)
	}

	// Overflow beyond maxStatsHosts (64) folds into "_other".
	var hs hostStats
	for i := 0; i < maxStatsHosts+20; i++ {
		hc := hs.get(fmt.Sprintf("Host-%03d.Example.:443", i))
		hc.plain.Add(1)
		hc.plainBytes.Add(10)
	}
	snap := hs.snapshot()
	if len(snap) != maxStatsHosts+1 {
		t.Fatalf("hostStats has %d buckets, want %d (%d + _other)", len(snap), maxStatsHosts+1, maxStatsHosts)
	}
	if other := snap[otherStatsHost]; other["plain"] != 20 || other["plain_bytes"] != 200 {
		t.Fatalf("_other bucket = %v, want plain=20 plain_bytes=200", other)
	}
}
