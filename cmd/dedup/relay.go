package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	hdrFrame   = "X-Edge-Dedup"         // "1" (EDG1) or "2" (EDG2) on a framed request
	hdrFrames  = "X-Edge-Dedup-Frames"  // on /health: frame versions the decoder accepts
	hdrLen     = "X-Edge-Dedup-Len"     // original body length
	hdrEpoch   = "X-Edge-Dedup-Epoch"   // decoder instance; on every decoder response
	hdrMissing = "X-Edge-Dedup-Missing" // 409: count of unknown references (hashes in body)
	hdrReset   = "X-Edge-Dedup-Reset"   // 409: decoder restarted, drop the whole index
	hdrH2C     = "X-Edge-Dedup-H2c"     // "1" on /health: the decoder also speaks HTTP/2 without TLS
	hdrDomains = "X-Edge-Dedup-Domains" // on /health: the origins the decoder accepts

	frameV1       = "edg1"
	frameV2       = "edg2"
	framesOffered = frameV1 + "," + frameV2
)

// dedupHost names the decoder itself; anytls servers route streams to it to
// their local decoder.
const dedupHost = "dedup.anytls.arpa"

// route is where a relay forwards requests.
type route struct {
	// url is nil for the HTTPS origin named by each request's Host.
	url *url.URL
	// table, if set instead of url, picks a plain HTTP service by Host.
	table *routeTable
	// via is an HTTP or SOCKS5 proxy in front of url, e.g. an anytls client.
	via *url.URL
	// upstreamHost sends url's host instead of the client's Host, as a public
	// HTTPS origin expects.
	upstreamHost bool
	// tls and resolve point origin requests at a test origin.
	tls     *tls.Config
	resolve map[string]string
}

func newProxy(up route) *httputil.ReverseProxy {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: time.Second,
		DisableCompression:    true,
	}
	if up.via != nil {
		transport.Proxy = http.ProxyURL(up.via)
	}
	if len(up.resolve) > 0 {
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if to, ok := up.resolve[addr]; ok {
				addr = to
			}
			return dialer.DialContext(ctx, network, addr)
		}
	}
	var rt http.RoundTripper = transport
	if up.url == nil && up.table == nil {
		// Like Sub2API's OpenAI transport: HTTP/2 with ping health checks.
		transport.ForceAttemptHTTP2 = true
		transport.TLSClientConfig = up.tls
		transport.HTTP2 = &http.HTTP2Config{SendPingTimeout: 15 * time.Second, PingTimeout: 15 * time.Second}
		rt = gzipLast(transport)
	}
	return &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			if up.table != nil {
				// The decoder only forwards hosts it found a service for.
				r.SetURL(r.In.Context().Value(serviceCtxKey{}).(*url.URL))
				r.Out.Host = r.In.Host
			} else if up.url == nil {
				r.Out.URL.Scheme = "https"
				r.Out.URL.Host = r.In.Host
				r.Out.Host = r.In.Host
			} else {
				r.SetURL(up.url)
				if !up.upstreamHost {
					r.Out.Host = r.In.Host
				}
			}
			// Reading the body already answered 100-continue on this hop.
			r.Out.Header.Del("Expect")
			// Rewrite drops forwarding headers; keep what Caddy set.
			for _, h := range []string{"X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
				if v, ok := r.In.Header[h]; ok {
					r.Out.Header[h] = v
				}
			}
		},
		Transport:     rt,
		FlushInterval: -1,
		ErrorLog:      log.Default(),
	}
}

// gzipLast sends a request carrying Go's own "Accept-Encoding: gzip" through
// a transport that adds the header itself, because Go writes it after every
// other header and an origin can see the order. That transport also
// decompresses the response, which the client then gets as identity.
func gzipLast(plain *http.Transport) http.RoundTripper {
	compress := plain.Clone()
	compress.DisableCompression = false
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if ae := req.Header["Accept-Encoding"]; len(ae) == 1 && ae[0] == "gzip" &&
			req.Method != http.MethodHead && req.Header.Get("Range") == "" {
			req = req.Clone(req.Context())
			req.Header.Del("Accept-Encoding")
			return compress.RoundTrip(req)
		}
		return plain.RoundTrip(req)
	})
}

type plainReason int

const (
	plainNone plainReason = iota
	plainUnhealthy
	plainMethod
	plainSmall
	plainChunked
	plainCoding
	plainTooLarge
	plainUpgrade
	plainBusy
	plainEncodeErr
	plainZstdFail
	plainReasonCount
)

var plainReasonNames = [plainReasonCount]string{
	plainUnhealthy: "unhealthy",
	plainMethod:    "method",
	plainSmall:     "small",
	plainChunked:   "chunked",
	plainCoding:    "coding",
	plainTooLarge:  "too_large",
	plainUpgrade:   "upgrade",
	plainBusy:      "busy",
	plainEncodeErr: "encode_err",
	plainZstdFail:  "zstd_fail",
}

const (
	maxStatsHosts  = 64
	otherStatsHost = "_other"
)

func normalizeHost(hostport string) string {
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(hostname(hostport))), ".")
	if h == "" {
		return otherStatsHost
	}
	return h
}

type hostCounters struct {
	framed        atomic.Int64
	plain         atomic.Int64
	originalBytes atomic.Int64
	sentBytes     atomic.Int64
	refBytes      atomic.Int64
	plainBytes    atomic.Int64
}

func (c *hostCounters) snapshot() map[string]int64 {
	return map[string]int64{
		"framed":         c.framed.Load(),
		"plain":          c.plain.Load(),
		"original_bytes": c.originalBytes.Load(),
		"sent_bytes":     c.sentBytes.Load(),
		"ref_bytes":      c.refBytes.Load(),
		"plain_bytes":    c.plainBytes.Load(),
	}
}

func (c *hostCounters) nonZero() bool {
	return c.framed.Load() != 0 || c.plain.Load() != 0 ||
		c.originalBytes.Load() != 0 || c.sentBytes.Load() != 0 ||
		c.refBytes.Load() != 0 || c.plainBytes.Load() != 0
}

type hostStats struct {
	mu    sync.RWMutex
	hosts map[string]*hostCounters
	other hostCounters
}

func (h *hostStats) get(hostport string) *hostCounters {
	name := normalizeHost(hostport)
	if name == otherStatsHost {
		return &h.other
	}
	h.mu.RLock()
	if c := h.hosts[name]; c != nil {
		h.mu.RUnlock()
		return c
	}
	h.mu.RUnlock()

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.hosts == nil {
		h.hosts = make(map[string]*hostCounters)
	}
	if c := h.hosts[name]; c != nil {
		return c
	}
	if len(h.hosts) >= maxStatsHosts {
		return &h.other
	}
	c := &hostCounters{}
	h.hosts[name] = c
	return c
}

func (h *hostStats) snapshot() map[string]map[string]int64 {
	h.mu.RLock()
	out := make(map[string]map[string]int64, len(h.hosts)+1)
	for name, c := range h.hosts {
		out[name] = c.snapshot()
	}
	h.mu.RUnlock()
	if h.other.nonZero() {
		out[otherStatsHost] = h.other.snapshot()
	}
	return out
}

func mergeHostStats(dst, src map[string]map[string]int64) {
	keys := make([]string, 0, len(src))
	for k := range src {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, host := range keys {
		stats := src[host]
		target := host
		if target != otherStatsHost {
			if _, exists := dst[target]; !exists {
				n := len(dst)
				if _, hasOther := dst[otherStatsHost]; hasOther {
					n--
				}
				if n >= maxStatsHosts {
					target = otherStatsHost
				}
			}
		}
		cur := dst[target]
		if cur == nil {
			cur = make(map[string]int64, len(stats))
			dst[target] = cur
		}
		for k, v := range stats {
			cur[k] += v
		}
	}
}

// countingReadCloser counts bytes read from a streamed request body without
// buffering it.
type countingReadCloser struct {
	rc        io.ReadCloser
	total     *atomic.Int64
	reason    *atomic.Int64
	hostBytes *atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if n > 0 {
		v := int64(n)
		if c.total != nil {
			c.total.Add(v)
		}
		if c.reason != nil {
			c.reason.Add(v)
		}
		if c.hostBytes != nil {
			c.hostBytes.Add(v)
		}
	}
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.rc.Close()
}

func wrapPlainBody(r *http.Request, total, reason, hostBytes *atomic.Int64) {
	if r.Body == nil || r.Body == http.NoBody || r.Header.Get("Upgrade") != "" {
		return
	}
	r.Body = &countingReadCloser{rc: r.Body, total: total, reason: reason, hostBytes: hostBytes}
}

type counters struct {
	framed, plain, retries, resets atomic.Int64
	misdelivered, fallbacks, busy  atomic.Int64
	original, sent, refBytes       atomic.Int64
	plainBytes                     atomic.Int64
	plainReason                    [plainReasonCount]atomic.Int64
	plainReasonBytes               [plainReasonCount]atomic.Int64
	// Encoder: zstd bodies framed, their compressed bytes, and those passed
	// on as they came. Decoder: bodies compressed again for the origin.
	zstd, zstdBytes, zstdPassed, zstdRestored atomic.Int64
	// Decoder: frames over its limits, answered with a plain resend.
	tooLarge atomic.Int64
}

// ---- encoder (egress side) ----------------------------------------------

type encoder struct {
	known     *lru
	recipes   *lru
	maxBody   int64
	epoch     atomic.Value // string; empty while no decoder is answering
	lastEpoch atomic.Value // string; the decoder the index belongs to
	unmarked  atomic.Int64 // consecutive responses without a decoder epoch
	proxy     *httputil.ReverseProxy
	base      http.RoundTripper
	// h2 reaches the decoder over HTTP/2 without TLS, pinged so that a path
	// that stops delivering fails the requests on it; nil where the path to
	// the decoder cannot carry it. useH2 is set while the decoder offers it.
	h2    http.RoundTripper
	useH2 atomic.Bool
	// zstdOK is set while the decoder can restore a zstd coding.
	zstdOK atomic.Bool
	// edg2OK is set while the decoder advertises edg2 on /health.
	edg2OK atomic.Bool
	// decoderDomains is the origin list the decoder last advertised on
	// /health; nil while it advertised none (an older decoder), which lets
	// the front fall back to its own intercept list.
	decoderDomains atomic.Pointer[domainList]
	stats          counters
	byHost         hostStats

	// inflight may be shared by the encoders of several exits.
	inflight *budget
	// inflightWait is how long a request may wait for inflight memory before
	// it goes out plain; a plain resend of a large body costs far longer.
	inflightWait time.Duration
	// origin, if set, sends a framed request straight to its origin when the
	// decoder cannot be reached.
	origin     http.RoundTripper
	compress   compression
	zstdWindow int
	zstdLevel  zstd.EncoderLevel
	// images, if set, measures (shadow) or applies (webp) re-encoding
	// screenshots. It only sees requests that are framed: one that passes
	// through plain (decoder down, body too large, no memory) keeps its PNGs.
	images *imageStage
}

// A path with no decoder (frpc pointed straight at the origin) answers without
// an epoch; after this many in a row the encoder stops framing.
const unmarkedLimit = 3

type frameCtxKey struct{}

// serviceCtxKey carries the service a routed decoder picked for a request.
type serviceCtxKey struct{}

type framedRequest struct {
	body []byte
	// coding is the Content-Encoding the client sent, undone in body; orig
	// is the body as the client sent it while body still equals its
	// decoding, else nil.
	coding string
	orig   []byte
	// recoded is body compressed again for a resend once images were
	// rewritten; resendBytes makes it at most once, under recodeMu.
	recodeMu     sync.Mutex
	recoded      []byte
	lits         []digest16
	recipeHashes []digest16
	held         *share
	known        *lru
	recipes      *lru
	edg2         bool
	host         *hostCounters
	settled      sync.Once
}

// settle ends the frame's claims on its literals and recipes, once: held if
// the decoder read the frame, else forgotten so that no later frame refers to them.
func (f *framedRequest) settle(read bool) {
	f.settled.Do(func() {
		f.known.settle(f.lits, read)
		if f.recipes != nil {
			f.recipes.settle(f.recipeHashes, read)
		}
	})
}

// done drops the body once a response or a final error is in: nothing will
// be resent after that.
func (f *framedRequest) done() {
	f.body = nil
	f.held.free()
}

func newEncoder(upstream route, indexBytes, maxBody int64) *encoder {
	e := &encoder{
		known:      newLRU(indexBytes),
		recipes:    newLRU(defaultRecipeBytes),
		maxBody:    maxBody,
		inflight:   &budget{},
		zstdWindow: defaultEDG2Window,
		zstdLevel:  zstd.SpeedDefault,
	}
	e.epoch.Store("")
	e.lastEpoch.Store("")
	e.proxy = newProxy(upstream)
	e.base = e.proxy.Transport
	if t, ok := e.base.(*http.Transport); ok && carriesH2C(upstream) {
		e.h2 = h2cTransport(t)
	}
	e.proxy.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return e.roundTrip(e.toDecoder(req), req)
	})
	e.proxy.ModifyResponse = func(resp *http.Response) error {
		if epoch := resp.Header.Get(hdrEpoch); epoch != "" {
			e.unmarked.Store(0)
			e.learnEpoch(epoch)
		} else if e.unmarked.Add(1) >= unmarkedLimit && e.epoch.Swap("") != "" {
			log.Printf("%d responses without a decoder epoch (last %d %s %s); framing paused",
				unmarkedLimit, resp.StatusCode, resp.Request.Method, resp.Request.URL.Path)
		}
		for _, h := range []string{hdrEpoch, hdrMissing, hdrReset} {
			resp.Header.Del(h)
		}
		return nil
	}
	return e
}

// readBody reads exactly n bytes into a single allocation. Growing a slice
// instead copies multi-MiB buffers in non-preemptible memmoves; on small ARM
// routers the GC's preemption signals then slow each request by seconds.
func readBody(r io.Reader, n int64) ([]byte, error) {
	b := make([]byte, n)
	_, err := io.ReadFull(r, b)
	return b, err
}

// carriesH2C reports whether HTTP/2 without TLS can reach up's decoder: an
// HTTP proxy would get the requests themselves, not a tunnel.
func carriesH2C(up route) bool {
	return up.url != nil && up.url.Scheme == "http" &&
		(up.via == nil || up.via.Scheme == "socks5" || up.via.Scheme == "socks5h")
}

func h2cTransport(plain *http.Transport) *http.Transport {
	t := plain.Clone()
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	t.Protocols = &protocols
	t.HTTP2 = &http.HTTP2Config{SendPingTimeout: decoderPing, PingTimeout: decoderPing}
	return t
}

// toDecoder is the transport for req to the decoder. An upgrade, such as a
// WebSocket, needs a connection of its own: HTTP/2 cannot carry one.
func (e *encoder) toDecoder(req *http.Request) http.RoundTripper {
	if e.h2 != nil && e.useH2.Load() && req.Header.Get("Upgrade") == "" {
		return e.h2
	}
	return e.base
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func (e *encoder) learnEpoch(epoch string) (reset bool) {
	if epoch == "" {
		return false
	}
	if e.epoch.Swap(epoch) == "" {
		log.Printf("decoder %s answering; framing on", epoch)
	}
	if old := e.lastEpoch.Swap(epoch); old != "" && old != epoch {
		// A different decoder instance: its cache and recipes are empty, and
		// it may not support EDG2 or zstd until /health confirms them.
		e.known.reset()
		e.recipes.reset()
		e.edg2OK.Store(false)
		e.zstdOK.Store(false)
		e.stats.resets.Add(1)
		log.Printf("decoder epoch %s -> %s; index reset", old, epoch)
		return true
	}
	return false
}

func (e *encoder) healthy() bool { return e.epoch.Load().(string) != "" }

func (e *encoder) pause(why string, err error) {
	if e.epoch.Swap("") != "" {
		log.Printf("%s: %v; framing paused", why, err)
	}
}

// probe asks the decoder for its epoch, through the same path as requests.
// A decoder that offers HTTP/2 is probed over it from then on; should that
// fail, the next probe goes over HTTP/1 again.
func (e *encoder) probe(ctx context.Context, decoder *url.URL) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, decoder.JoinPath("/health").String(), nil)
	req.Host = dedupHost
	resp, err := e.toDecoder(req).RoundTrip(req)
	if err != nil {
		e.offerH2(false)
		e.zstdOK.Store(false)
		e.edg2OK.Store(false)
		e.decoderDomains.Store(nil)
		e.pause("decoder probe", err)
		return
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if epoch := resp.Header.Get(hdrEpoch); resp.StatusCode == http.StatusNoContent && epoch != "" {
		e.learnEpoch(epoch)
		e.offerH2(resp.Header.Get(hdrH2C) == "1")
		e.zstdOK.Store(offersCoding(resp.Header.Get(hdrCodings), codingZstd))
		e.edg2OK.Store(offersCoding(resp.Header.Get(hdrFrames), frameV2))
		e.learnDomains(resp.Header)
		return
	}
	e.offerH2(false)
	e.zstdOK.Store(false)
	e.edg2OK.Store(false)
	e.decoderDomains.Store(nil)
	e.pause("decoder probe", errStatus(resp.StatusCode))
}

// learnDomains records the origins the decoder accepts, as its /health
// advertised them. No header at all means an older decoder, which then gets
// the front's own intercept list as before.
func (e *encoder) learnDomains(header http.Header) {
	values, present := header[http.CanonicalHeaderKey(hdrDomains)]
	if !present {
		e.decoderDomains.Store(nil)
		return
	}
	list, err := parseDomains(strings.Join(values, ","))
	if err != nil {
		// An empty list accepts nothing, which is what the decoder does.
		list = domainList{}
	}
	e.decoderDomains.Store(&list)
}

// accepts reports whether the decoder takes requests for host: only what it
// advertised, or, when it advertised no list, what the local intercept list
// covers (the behaviour of a decoder from before the list was advertised).
func (e *encoder) accepts(host string, local domainList) bool {
	if list := e.decoderDomains.Load(); list != nil {
		return list.match(host)
	}
	return local.match(host)
}

func (e *encoder) offerH2(on bool) {
	if e.h2 != nil && e.useH2.Swap(on) != on && on {
		log.Printf("decoder speaks HTTP/2; frames share one pinged connection")
	}
}

type errStatus int

func (s errStatus) Error() string { return "status " + strconv.Itoa(int(s)) }

func (e *encoder) skipReason(r *http.Request) plainReason {
	if !e.healthy() {
		return plainUnhealthy
	}
	if r.Header.Get("Upgrade") != "" {
		return plainUpgrade
	}
	if r.Method != http.MethodPost && r.Method != http.MethodPut && r.Method != http.MethodPatch {
		return plainMethod
	}
	if r.ContentLength < 0 {
		return plainChunked
	}
	if r.ContentLength > e.maxBody {
		return plainTooLarge
	}
	coding := requestCoding(r.Header)
	if coding != "" && !(coding == codingZstd && e.zstdOK.Load()) {
		return plainCoding
	}
	if r.ContentLength <= minChunk {
		return plainSmall
	}
	return plainNone
}

func (e *encoder) eligible(r *http.Request) bool {
	return e.skipReason(r) == plainNone
}

func (e *encoder) recordPlainStream(r *http.Request, reason plainReason) {
	e.stats.plain.Add(1)
	e.stats.plainReason[reason].Add(1)
	hs := e.byHost.get(r.Host)
	hs.plain.Add(1)
	wrapPlainBody(r, &e.stats.plainBytes, &e.stats.plainReasonBytes[reason], &hs.plainBytes)
}

func (e *encoder) recordPlainBytes(r *http.Request, reason plainReason, n int64) {
	e.stats.plain.Add(1)
	e.stats.plainReason[reason].Add(1)
	hs := e.byHost.get(r.Host)
	hs.plain.Add(1)
	if n > 0 {
		e.stats.plainBytes.Add(n)
		e.stats.plainReasonBytes[reason].Add(n)
		hs.plainBytes.Add(n)
	}
}

// budget bounds the bytes held by requests being framed or rebuilt.
type budget struct {
	limit int64 // 0 is no limit
	used  atomic.Int64

	mu    sync.Mutex
	freed chan struct{} // closed on the next release, while someone waits
}

// requestOverhead is what a request holds besides its body and frame: flate
// writers alone allocate 0.3-0.8 MiB each.
const requestOverhead = 2 << 20

func (b *budget) reserve(n int64) bool {
	if b.limit == 0 {
		return true
	}
	if b.used.Add(n) > b.limit {
		b.used.Add(-n)
		return false
	}
	return true
}

func (b *budget) release(n int64) {
	if b.limit != 0 {
		b.used.Add(-n)
		b.mu.Lock()
		if b.freed != nil {
			close(b.freed)
			b.freed = nil
		}
		b.mu.Unlock()
	}
}

// take reserves n bytes as a share, or returns nil when over the limit.
func (b *budget) take(n int64) *share {
	if !b.reserve(n) {
		return nil
	}
	return &share{b: b, n: n}
}

// takeWithin is take, waiting up to wait for other shares to shrink.
func (b *budget) takeWithin(ctx context.Context, n int64, wait time.Duration) *share {
	if s := b.take(n); s != nil || wait <= 0 || n > b.limit {
		return s
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		// Subscribe before retrying, so a release in between is not missed.
		b.mu.Lock()
		if b.freed == nil {
			b.freed = make(chan struct{})
		}
		freed := b.freed
		b.mu.Unlock()
		if s := b.take(n); s != nil {
			return s
		}
		select {
		case <-freed:
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return nil
		}
	}
}

// share is one request's part of a budget. It shrinks as its buffers become
// garbage; free may be called any number of times.
type share struct {
	mu sync.Mutex
	b  *budget
	n  int64
}

func (s *share) shrink(to int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if to < s.n {
		s.b.release(s.n - to)
		s.n = to
	}
}

func (s *share) free() { s.shrink(0) }

// grow adds n bytes to the share, waiting up to wait for the budget; on
// false the share is as it was.
func (s *share) grow(ctx context.Context, n int64, wait time.Duration) bool {
	if n <= 0 {
		return true
	}
	extra := s.b.takeWithin(ctx, n, wait)
	if extra == nil {
		return false
	}
	s.mu.Lock()
	s.n += extra.n
	s.mu.Unlock()
	return true
}

// releasingBody serves b once and drops it, calling done, when the transport
// has read it to the end or closed it. A streamed answer can last minutes;
// the request body is not needed for any of it.
type releasingBody struct {
	mu   sync.Mutex
	b    []byte
	done func()
}

func (r *releasingBody) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.b) == 0 {
		r.dropLocked()
		return 0, io.EOF
	}
	n := copy(p, r.b)
	r.b = r.b[n:]
	return n, nil
}

func (r *releasingBody) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dropLocked()
	return nil
}

func (r *releasingBody) dropLocked() {
	r.b = nil
	if r.done != nil {
		r.done()
		r.done = nil
	}
}

func (e *encoder) encode(body []byte, edg2 bool) (encodeResult, error) {
	if edg2 {
		return encodeFrame2(body, e.known, e.recipes, e.compress, edg2Options{
			zstdWindow: e.zstdWindow,
			zstdLevel:  e.zstdLevel,
		})
	}
	return encodeFrame(body, e.known, e.compress)
}

func frameHeaderValue(edg2 bool) string {
	if edg2 {
		return "2"
	}
	return "1"
}

func (e *encoder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if reason := e.skipReason(r); reason != plainNone {
		e.recordPlainStream(r, reason)
		e.proxy.ServeHTTP(w, r)
		return
	}
	// The body and a frame, which is at most about as large.
	held := e.inflight.takeWithin(r.Context(), 2*r.ContentLength+requestOverhead, e.inflightWait)
	if held == nil {
		e.stats.busy.Add(1)
		e.recordPlainStream(r, plainBusy)
		e.proxy.ServeHTTP(w, r)
		return
	}
	defer held.free()
	body, err := readBody(r.Body, r.ContentLength)
	if err != nil {
		http.Error(w, "request body read failed", http.StatusBadRequest)
		return
	}
	coding, raw := requestCoding(r.Header), body
	if coding == codingZstd {
		var ok bool
		body, ok = e.decodeZstd(r.Context(), raw, held)
		if !ok {
			// Not decodable, too large, empty or no memory: on as it came,
			// holding no more than the body itself.
			held.shrink(int64(len(raw)))
			e.stats.zstdPassed.Add(1)
			e.recordPlainBytes(r, plainZstdFail, int64(len(raw)))
			r.Body = io.NopCloser(bytes.NewReader(raw))
			e.proxy.ServeHTTP(w, r)
			return
		}
		e.stats.zstd.Add(1)
		e.stats.zstdBytes.Add(int64(len(raw)))
		r.Header.Del("Content-Encoding")
	}
	decoded := body
	if e.images != nil {
		body = e.images.process(r.Context(), body)
	}
	useEDG2 := e.edg2OK.Load()
	framed := &framedRequest{
		body:    body,
		coding:  coding,
		held:    held,
		known:   e.known,
		recipes: e.recipes,
		edg2:    useEDG2,
	}
	if coding == codingZstd && len(body) > 0 && &body[0] == &decoded[0] {
		// No image was rewritten: a resend can carry the client's own bytes.
		framed.orig = raw
	}
	res, err := e.encode(body, useEDG2)
	if err != nil {
		e.known.settle(res.litHashes, false)
		e.recipes.settle(res.recipeHashes, false)
		log.Printf("encode: %v; sending plain", err)
		plain, err := plainCopy(r, framed)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		e.recordPlainBytes(r, plainEncodeErr, plain.ContentLength)
		e.proxy.ServeHTTP(w, plain)
		return
	}
	// Only the body, kept for resends, and the frame are still referenced.
	held.shrink(int64(len(body) + len(framed.orig) + len(res.frame)))
	hs := e.byHost.get(r.Host)
	framed.host = hs
	e.stats.framed.Add(1)
	e.stats.original.Add(int64(len(body)))
	e.stats.sent.Add(int64(len(res.frame)))
	e.stats.refBytes.Add(int64(res.refBytes))
	hs.framed.Add(1)
	hs.originalBytes.Add(int64(len(body)))
	hs.sentBytes.Add(int64(len(res.frame)))
	hs.refBytes.Add(int64(res.refBytes))
	framed.lits = res.litHashes
	framed.recipeHashes = res.recipeHashes
	// Unanswered claims would keep their chunks/recipes from being referenced.
	defer framed.settle(false)
	r = r.WithContext(context.WithValue(r.Context(), frameCtxKey{}, framed))
	kept := int64(len(body) + len(framed.orig))
	r.Body = &releasingBody{b: res.frame, done: func() { held.shrink(kept) }}
	r.ContentLength = int64(len(res.frame))
	if coding != "" {
		r.Header.Set(hdrCoding, coding)
	}
	r.Header.Set(hdrFrame, frameHeaderValue(useEDG2))
	r.Header.Set(hdrLen, strconv.Itoa(len(body)))
	r.Header.Set(hdrEpoch, e.epoch.Load().(string))
	e.proxy.ServeHTTP(w, r)
}

func (e *encoder) roundTrip(base http.RoundTripper, req *http.Request) (*http.Response, error) {
	framed, _ := req.Context().Value(frameCtxKey{}).(*framedRequest)
	resp, err := e.send(base, req, framed)
	if framed != nil {
		framed.done()
	}
	return resp, err
}

func (e *encoder) send(base http.RoundTripper, req *http.Request, framed *framedRequest) (*http.Response, error) {
	resp, err := base.RoundTrip(req)
	if err != nil {
		if req.Context().Err() == nil {
			// A client that left says nothing about the decoder.
			e.pause("decoder request", err)
		}
		if framed != nil {
			// The decoder may never have read the frame. Should it have, the
			// chunks only travel once more as literals.
			framed.settle(false)
		}
		if framed != nil && e.origin != nil && req.Context().Err() == nil {
			// The body is still here; without a decoder only the origin is left.
			if direct, perr := plainCopy(req, framed); perr == nil {
				e.stats.fallbacks.Add(1)
				direct.URL.Scheme, direct.URL.Host = "https", req.Host
				return e.origin.RoundTrip(direct)
			}
		}
		return resp, err
	}
	if framed == nil {
		return resp, nil
	}
	if resp.Header.Get(hdrEpoch) == "" {
		// Something other than a decoder read the frame, e.g. a pooled connection
		// that still leads straight to the origin after a frpc change.
		return e.misdelivered(base, req, framed, resp)
	}
	if resp.StatusCode != http.StatusConflict || resp.Header.Get(hdrMissing) == "" {
		framed.settle(true)
		return resp, nil
	}
	// The decoder lacks some chunks: forget them and try one reframed retry
	// before falling back to a plain resend. It cached the frame's literals
	// all the same, unless it was too busy or over limit to read the frame.
	readByDecoder := resp.Header.Get(hdrMissing) != "0"
	framed.settle(readByDecoder)
	hashes, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	resetByEpoch := e.learnEpoch(resp.Header.Get(hdrEpoch))
	e.applyConflict(resp, hashes, readByDecoder, framed.edg2, resetByEpoch)
	e.stats.retries.Add(1)
	if !readByDecoder {
		return e.resend(base, req, framed)
	}
	return e.reframe(base, req, framed)
}

func (e *encoder) applyConflict(resp *http.Response, hashes []byte, readByDecoder, edg2, resetByEpoch bool) {
	if resp.Header.Get(hdrReset) != "" {
		if !resetByEpoch {
			e.known.reset()
			e.recipes.reset()
			e.stats.resets.Add(1)
		}
		return
	}
	if !readByDecoder {
		return
	}
	if edg2 {
		const entrySize = 1 + len(digest16{})
		for i := 0; i+entrySize <= len(hashes); i += entrySize {
			var key digest16
			copy(key[:], hashes[i+1:])
			switch hashes[i] {
			case 'C':
				e.known.remove(key)
			case 'M':
				e.recipes.remove(key)
			}
		}
		return
	}
	for i := 0; i+len(digest{}) <= len(hashes); i += len(digest{}) {
		var d digest
		copy(d[:], hashes[i:])
		e.known.remove(digestKey(d))
	}
}

// reframe builds and sends a single second frame after a 409 missing/reset so
// that only the absent chunks/recipes travel again (and populate the decoder's
// cache after a restart). Any failure or second 409 falls back to plainCopy.
func (e *encoder) reframe(base http.RoundTripper, req *http.Request, framed *framedRequest) (*http.Response, error) {
	epoch := e.epoch.Load().(string)
	if epoch == "" || framed.body == nil {
		return e.resend(base, req, framed)
	}
	retryHeld := e.inflight.takeWithin(req.Context(), int64(len(framed.body))+requestOverhead, e.inflightWait)
	if retryHeld == nil {
		return e.resend(base, req, framed)
	}
	defer retryHeld.free()
	useEDG2 := e.edg2OK.Load()
	res, err := e.encode(framed.body, useEDG2)
	if err != nil {
		e.known.settle(res.litHashes, false)
		e.recipes.settle(res.recipeHashes, false)
		retryHeld.free()
		return e.resend(base, req, framed)
	}
	retryHeld.shrink(int64(len(res.frame)))
	var settled sync.Once
	settle := func(read bool) {
		settled.Do(func() {
			e.known.settle(res.litHashes, read)
			e.recipes.settle(res.recipeHashes, read)
		})
	}
	defer settle(false)

	e.stats.sent.Add(int64(len(res.frame)))
	if framed.host != nil {
		framed.host.sentBytes.Add(int64(len(res.frame)))
	}
	retryReq := req.Clone(req.Context())
	retryReq.Body = &releasingBody{b: res.frame, done: retryHeld.free}
	retryReq.ContentLength = int64(len(res.frame))
	retryReq.GetBody = nil
	if framed.coding != "" {
		retryReq.Header.Set(hdrCoding, framed.coding)
	}
	retryReq.Header.Set(hdrFrame, frameHeaderValue(useEDG2))
	retryReq.Header.Set(hdrLen, strconv.Itoa(len(framed.body)))
	retryReq.Header.Set(hdrEpoch, epoch)

	resp, err := base.RoundTrip(retryReq)
	if err != nil {
		if req.Context().Err() == nil {
			e.pause("decoder request", err)
		}
		settle(false)
		retryHeld.free()
		if e.origin != nil && req.Context().Err() == nil {
			if direct, perr := plainCopy(req, framed); perr == nil {
				e.stats.fallbacks.Add(1)
				direct.URL.Scheme, direct.URL.Host = "https", req.Host
				return e.origin.RoundTrip(direct)
			}
		}
		return resp, err
	}
	if resp.Header.Get(hdrEpoch) == "" {
		settle(false)
		retryHeld.free()
		return e.misdelivered(base, req, framed, resp)
	}
	if resp.StatusCode == http.StatusConflict && resp.Header.Get(hdrMissing) != "" {
		readByDecoder := resp.Header.Get(hdrMissing) != "0"
		settle(readByDecoder)
		hashes, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		resetByEpoch := e.learnEpoch(resp.Header.Get(hdrEpoch))
		e.applyConflict(resp, hashes, readByDecoder, useEDG2, resetByEpoch)
		e.stats.retries.Add(1)
		retryHeld.free()
		return e.resend(base, req, framed)
	}
	settle(true)
	return resp, nil
}

// misdelivered handles a frame answered without a decoder epoch. A 4xx means
// the reader rejected it unprocessed, so the original is resent; anything else
// is returned as is, because resending could run the request twice.
func (e *encoder) misdelivered(base http.RoundTripper, req *http.Request, framed *framedRequest, resp *http.Response) (*http.Response, error) {
	framed.settle(false)
	if e.epoch.Swap("") != "" {
		log.Printf("frame %s %s answered %d without a decoder epoch; framing paused", req.Method, req.URL.Path, resp.StatusCode)
	}
	if t, ok := base.(interface{ CloseIdleConnections() }); ok {
		t.CloseIdleConnections()
	}
	if resp.StatusCode < 400 || resp.StatusCode >= 500 {
		return resp, nil
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	e.stats.misdelivered.Add(1)
	return e.resend(base, req, framed)
}

// resend sends the body itself in place of the frame.
func (e *encoder) resend(base http.RoundTripper, req *http.Request, framed *framedRequest) (*http.Response, error) {
	plain, err := plainCopy(req, framed)
	if err != nil {
		return nil, err
	}
	return base.RoundTrip(plain)
}

// errAnswered is a resend asked for after the request was answered, when its
// body is gone.
var errAnswered = errors.New("dedup: resend of a request already answered")

// resendBytes is the body in the client's zstd: its own bytes unless images
// were rewritten, which they would undo. ok is false once done dropped the
// body.
func (f *framedRequest) resendBytes() ([]byte, bool) {
	if f.orig != nil {
		return f.orig, true
	}
	f.recodeMu.Lock()
	defer f.recodeMu.Unlock()
	if f.recoded == nil {
		if f.body == nil {
			return nil, false
		}
		f.recoded = encodeZstd(f.body)
	}
	return f.recoded, true
}

// plainCopy is req carrying the body itself, in the coding the client sent.
// It fails once done has dropped the body: never a request with none.
func plainCopy(req *http.Request, framed *framedRequest) (*http.Request, error) {
	if framed.body == nil {
		return nil, errAnswered
	}
	plain := req.Clone(req.Context())
	body := framed.body
	if framed.coding == codingZstd {
		var ok bool
		if body, ok = framed.resendBytes(); !ok {
			return nil, errAnswered
		}
		plain.Header.Set("Content-Encoding", codingZstd)
	}
	plain.Body = &releasingBody{b: body}
	plain.ContentLength = int64(len(body))
	plain.GetBody = nil
	for _, h := range []string{hdrFrame, hdrLen, hdrEpoch, hdrCoding} {
		plain.Header.Del(h)
	}
	return plain, nil
}

func (e *encoder) snapshot() map[string]any {
	entries, used := e.known.stats()
	orig, sent := e.stats.original.Load(), e.stats.sent.Load()
	ratio := 0.0
	if sent > 0 {
		ratio = float64(orig) / float64(sent)
	}
	plainReasons := map[string]int64{}
	for i := plainReason(1); i < plainReasonCount; i++ {
		if n := e.stats.plainReason[i].Load(); n > 0 {
			plainReasons[plainReasonNames[i]] = n
		}
	}
	snap := map[string]any{
		"role": "encode", "epoch": e.epoch.Load(), "framed": e.stats.framed.Load(), "plain": e.stats.plain.Load(),
		"plain_bytes": e.stats.plainBytes.Load(), "plain_reasons": plainReasons,
		"plain_chunked_bytes":   e.stats.plainReasonBytes[plainChunked].Load(),
		"plain_coding_bytes":    e.stats.plainReasonBytes[plainCoding].Load(),
		"plain_too_large_bytes": e.stats.plainReasonBytes[plainTooLarge].Load(),
		"retries":               e.stats.retries.Load(), "resets": e.stats.resets.Load(), "misdelivered": e.stats.misdelivered.Load(),
		"fallbacks": e.stats.fallbacks.Load(), "busy": e.stats.busy.Load(), "inflight_bytes": e.inflight.used.Load(),
		"original_bytes": orig, "sent_bytes": sent, "ref_bytes": e.stats.refBytes.Load(), "ratio": ratio,
		"index_entries": entries, "index_bytes": used,
		// zstd bodies framed after decoding, the bytes they came as, and
		// those passed on undecoded; zstd_ok while the decoder restores zstd.
		"zstd": e.stats.zstd.Load(), "zstd_bytes": e.stats.zstdBytes.Load(),
		"zstd_passed": e.stats.zstdPassed.Load(), "zstd_ok": e.zstdOK.Load(),
		"edg2_ok": e.edg2OK.Load(),
		"by_host": e.byHost.snapshot(),
	}
	if e.images != nil {
		snap["images"] = e.images.snapshot()
	}
	return snap
}

// ---- decoder (LAN side) --------------------------------------------------

type decoder struct {
	cache        *lru
	recipes      *recipeLRU
	inflight     budget
	inflightWait time.Duration
	maxFrame     int64
	maxBody      int64
	epoch        string
	proxy        *httputil.ReverseProxy
	stats        counters
	byHost       hostStats
	misses       atomic.Int64
	// hosts, if set, are the only origins requests may name; domains keeps
	// the same list, which -domains-file may replace on SIGHUP.
	hosts   domainList
	domains *domainSet
	// routes, if set, map each Host to its service; others are refused.
	routes *routeTable
	// h2c is set once a server that also speaks HTTP/2 without TLS serves it.
	h2c bool
}

// decoderPing is how long either end of a decoder connection waits for a
// frame before it pings, and then for the answer. An exit path that stops
// delivering, while the TCP connection under it still retransmits for a
// quarter of an hour, is found within about twice this.
var decoderPing = 15 * time.Second

// newDecoderServer serves d over HTTP/1 and over HTTP/2 without TLS; fronts
// that saw hdrH2C send all their frames over one pinged connection.
func newDecoderServer(d *decoder) *http.Server {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	d.h2c = true
	return &http.Server{
		Handler:           d,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
		Protocols:         &protocols,
		HTTP2: &http.HTTP2Config{
			SendPingTimeout: decoderPing,
			PingTimeout:     decoderPing,
			// The default 1 MiB per connection would cap the frames sharing
			// one at about 1 MiB per round trip.
			MaxReceiveBufferPerConnection: 16 << 20,
			MaxReceiveBufferPerStream:     8 << 20,
		},
	}
}

func newDecoder(upstream route, cacheBytes, maxBody int64) *decoder {
	var b [8]byte
	rand.Read(b[:])
	d := &decoder{
		cache:        newLRU(cacheBytes),
		recipes:      newRecipeLRU(defaultRecipeBytes),
		inflightWait: 2 * time.Second,
		maxBody:      maxBody,
		maxFrame:     maxBody + maxBody/8 + 4096,
		epoch:        hex.EncodeToString(b[:]),
	}
	d.routes = upstream.table
	d.proxy = newProxy(upstream)
	d.proxy.ModifyResponse = func(resp *http.Response) error {
		resp.Header.Set(hdrEpoch, d.epoch)
		return nil
	}
	d.proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("upstream %s %s: %v", r.Method, r.URL.Path, err)
		w.Header().Set(hdrEpoch, d.epoch)
		w.WriteHeader(http.StatusBadGateway)
	}
	return d
}

// allowed reports whether requests may name host: a decoder without a list
// accepts any host, as it always did.
func (d *decoder) allowed(host string) bool {
	if d.domains != nil {
		return d.domains.match(host)
	}
	return d.hosts == nil || d.hosts.match(host)
}

// hostList is the origins the decoder accepts, for logging.
func (d *decoder) hostList() []string {
	if d.domains != nil {
		return d.domains.get()
	}
	return d.hosts
}

// forward proxies r. Proxied answers get the epoch from ModifyResponse or
// ErrorHandler, because relaying an upstream 1xx clears w.Header().
func (d *decoder) forward(w http.ResponseWriter, r *http.Request) {
	w.Header().Del(hdrEpoch)
	d.proxy.ServeHTTP(w, r)
}

func (d *decoder) reject(w http.ResponseWriter, r *http.Request, msg string, err error) {
	log.Printf("reject %s %s: %s: %v", r.Method, r.URL.Path, msg, err)
	http.Error(w, msg, http.StatusBadRequest)
}

func (d *decoder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Every answer, including errors, tells the encoder a decoder is here.
	w.Header().Set(hdrEpoch, d.epoch)
	if host := hostname(r.Host); host == dedupHost {
		if r.URL.Path != "/health" {
			http.NotFound(w, r)
			return
		}
		if d.h2c {
			w.Header().Set(hdrH2C, "1")
		}
		w.Header().Set(hdrCodings, codingZstd)
		w.Header().Set(hdrFrames, framesOffered)
		// The front frames only what this list admits; an empty list
		// advertises none, and a front that finds no header at all is
		// talking to an older decoder.
		if d.domains != nil {
			w.Header().Set(hdrDomains, d.domains.String())
		} else if d.hosts != nil {
			w.Header().Set(hdrDomains, strings.Join(d.hosts, ","))
		}
		w.WriteHeader(http.StatusNoContent)
		return
	} else if !d.allowed(host) {
		log.Printf("refused %s %s for host %q", r.Method, r.URL.Path, r.Host)
		http.Error(w, "host not allowed", http.StatusForbidden)
		return
	} else if d.routes != nil {
		service := d.routes.lookup(r.Host)
		if service == nil {
			log.Printf("refused %s %s for host %q: no route", r.Method, r.URL.Path, r.Host)
			http.Error(w, "host not routed", http.StatusForbidden)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), serviceCtxKey{}, service))
	}
	frameVer := r.Header.Get(hdrFrame)
	if frameVer == "" {
		d.stats.plain.Add(1)
		hs := d.byHost.get(r.Host)
		hs.plain.Add(1)
		wrapPlainBody(r, &d.stats.plainBytes, nil, &hs.plainBytes)
		for _, h := range []string{hdrFrame, hdrLen, hdrEpoch, hdrCoding} {
			r.Header.Del(h)
		}
		d.forward(w, r)
		return
	}
	if frameVer != "1" && frameVer != "2" {
		io.Copy(io.Discard, r.Body)
		w.Header().Set(hdrMissing, "0")
		w.WriteHeader(http.StatusConflict)
		return
	}
	want, err := strconv.Atoi(r.Header.Get(hdrLen))
	var held *share
	if err != nil || want <= 0 || int64(want) > d.maxBody || r.ContentLength <= 0 || r.ContentLength > d.maxFrame {
		// Not a frame this decoder takes (its -max-body-mib may be below
		// the encoder's).
		d.stats.tooLarge.Add(1)
	} else if held = d.inflight.takeWithin(r.Context(), r.ContentLength+int64(want)+requestOverhead, d.inflightWait); held == nil {
		d.stats.busy.Add(1)
	}
	if held == nil {
		// Missing nothing: the encoder resends the original, which streams
		// through unbuffered. Draining keeps the connection usable.
		io.Copy(io.Discard, r.Body)
		w.Header().Set(hdrMissing, "0")
		w.WriteHeader(http.StatusConflict)
		return
	}
	defer held.free()
	frame, err := readBody(r.Body, r.ContentLength)
	if err != nil {
		d.reject(w, r, "dedup frame read failed", err)
		return
	}
	var body []byte
	var missingBody []byte
	var missingCount int
	if frameVer == "2" {
		var missingChunks, missingRecipes []digest16
		body, missingChunks, missingRecipes, err = decodeFrame2(frame, want, d.cache, d.recipes)
		if err != nil {
			d.reject(w, r, "bad dedup frame", err)
			return
		}
		missingCount = len(missingChunks) + len(missingRecipes)
		if missingCount > 0 {
			missingBody = make([]byte, 0, missingCount*(1+len(digest16{})))
			for _, h := range missingChunks {
				missingBody = append(missingBody, 'C')
				missingBody = append(missingBody, h[:]...)
			}
			for _, rid := range missingRecipes {
				missingBody = append(missingBody, 'M')
				missingBody = append(missingBody, rid[:]...)
			}
		}
	} else {
		var missing []digest
		body, missing, err = decodeFrame(frame, want, d.cache)
		if err != nil {
			d.reject(w, r, "bad dedup frame", err)
			return
		}
		missingCount = len(missing)
		if missingCount > 0 {
			missingBody = make([]byte, 0, missingCount*len(digest{}))
			for _, m := range missing {
				missingBody = append(missingBody, m[:]...)
			}
		}
	}
	// The frame is garbage; the rebuilt body is held until sent upstream.
	held.shrink(int64(want))
	if missingCount > 0 {
		d.misses.Add(int64(missingCount))
		w.Header().Set(hdrMissing, strconv.Itoa(missingCount))
		if r.Header.Get(hdrEpoch) != d.epoch {
			w.Header().Set(hdrReset, "1")
		}
		w.WriteHeader(http.StatusConflict)
		w.Write(missingBody)
		return
	}
	hs := d.byHost.get(r.Host)
	d.stats.framed.Add(1)
	d.stats.original.Add(int64(len(body)))
	d.stats.sent.Add(int64(len(frame)))
	hs.framed.Add(1)
	hs.originalBytes.Add(int64(len(body)))
	hs.sentBytes.Add(int64(len(frame)))
	switch coding := r.Header.Get(hdrCoding); coding {
	case "":
	case codingZstd:
		// The client sent zstd: so does the origin get it.
		// held keeps covering the plain body's size until the answer.
		body = encodeZstd(body)
		r.Header.Set("Content-Encoding", codingZstd)
		d.stats.zstdRestored.Add(1)
	default:
		log.Printf("unknown dedup coding %q; sending the body plain", coding)
	}
	r.Body = &releasingBody{b: body, done: held.free}
	r.ContentLength = int64(len(body))
	for _, h := range []string{hdrFrame, hdrLen, hdrEpoch, hdrCoding} {
		r.Header.Del(h)
	}
	d.forward(w, r)
}

func (d *decoder) snapshot() map[string]any {
	entries, used := d.cache.stats()
	return map[string]any{
		"role": "decode", "epoch": d.epoch, "framed": d.stats.framed.Load(), "plain": d.stats.plain.Load(),
		"plain_bytes":  d.stats.plainBytes.Load(),
		"missing_refs": d.misses.Load(), "busy": d.stats.busy.Load(), "inflight_bytes": d.inflight.used.Load(),
		"original_bytes": d.stats.original.Load(), "frame_bytes": d.stats.sent.Load(),
		"cache_entries": entries, "cache_bytes": used, "zstd_restored": d.stats.zstdRestored.Load(),
		"too_large": d.stats.tooLarge.Load(),
		"by_host":   d.byHost.snapshot(),
	}
}
