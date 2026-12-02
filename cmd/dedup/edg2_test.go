package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// newEDG2Chain sets up an encoder+decoder chain with /health probed so EDG2 is negotiated.
func newEDG2Chain(t *testing.T, decoderCache int64) *chain {
	t.Helper()
	c := &chain{origin: &origin{}}
	c.origSrv = httptest.NewServer(c.origin)
	c.dec = newDecoder(direct(t, c.origSrv.URL), decoderCache, 64<<20)
	c.decSrv = httptest.NewServer(c.dec)
	c.enc = newEncoder(direct(t, c.decSrv.URL), decoderCache*9/10, 64<<20)
	c.enc.probe(context.Background(), mustURL(t, c.decSrv.URL))
	c.encSrv = httptest.NewServer(c.enc)
	t.Cleanup(func() { c.encSrv.Close(); c.decSrv.Close(); c.origSrv.Close() })
	if !c.enc.edg2OK.Load() {
		t.Fatal("probe did not negotiate EDG2")
	}
	if ok, _ := c.enc.snapshot()["edg2_ok"].(bool); !ok {
		t.Fatalf("encoder snapshot missing edg2_ok=true: %v", c.enc.snapshot())
	}
	return c
}

// TestEDG2MultiTurnConversation verifies Turn 1 (build chunks) -> Turn 2 ('D',
// shorter than 'R'-only) -> Turn 3 ('M', far smaller than EDG1).
func TestEDG2MultiTurnConversation(t *testing.T) {
	c := newEDG2Chain(t, 64<<20)

	// Record every raw frame received by the decoder.
	type captured struct {
		ver   string
		frame []byte
	}
	var mu sync.Mutex
	var caps []captured
	c.decSrv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(raw))
		r.ContentLength = int64(len(raw))
		mu.Lock()
		caps = append(caps, captured{ver: r.Header.Get(hdrFrame), frame: raw})
		mu.Unlock()
		c.dec.ServeHTTP(w, r)
	})

	// Large multi-chunk history (~2 MiB) so recipes dominate Turn 3 savings.
	history := prose(2 << 20)
	turn1 := append([]byte(`{"turns":[`), history...)
	turn1 = append(turn1, []byte(`]}`)...)
	turn2 := append([]byte(`{"turns":[`), history...)
	turn2 = append(turn2, []byte(`,{"t":2}]}`)...)
	turn3 := append([]byte(`{"turns":[`), history...)
	turn3 = append(turn3, []byte(`,{"t":2},{"t":3}]}`)...)

	// Turn 1: upload chunks as literals.
	c.post(t, turn1)
	// Turn 2: history is held -> defines recipes ('D').
	c.post(t, turn2)
	// Turn 3: recipes from Turn 2 are held -> emits macros ('M').
	c.post(t, turn3)
	// Turn 4: identical resend of Turn 3 -> pure cached history (0 literals).
	c.post(t, turn3)

	mu.Lock()
	got := append([]captured(nil), caps...)
	mu.Unlock()
	if len(got) != 4 {
		t.Fatalf("decoder saw %d requests, want 4", len(got))
	}
	for i, cap := range got {
		if cap.ver != "2" {
			t.Fatalf("turn %d: X-Edge-Dedup = %q, want 2", i+1, cap.ver)
		}
	}
	tags1 := inspectEDG2Tags(t, got[0].frame)
	tags2 := inspectEDG2Tags(t, got[1].frame)
	tags3 := inspectEDG2Tags(t, got[2].frame)
	tags4 := inspectEDG2Tags(t, got[3].frame)
	if tags1.L == 0 || tags1.D != 0 || tags1.M != 0 {
		t.Fatalf("turn 1 tags = %+v, want L>0 D=0 M=0", tags1)
	}
	if tags2.D == 0 || tags2.M != 0 {
		t.Fatalf("turn 2 tags = %+v, want D>0 M=0", tags2)
	}
	if tags3.M == 0 {
		t.Fatalf("turn 3 tags = %+v, want M>0", tags3)
	}
	if tags4.M == 0 || tags4.L != 0 {
		t.Fatalf("turn 4 tags = %+v, want M>0 L=0", tags4)
	}

	// Verify Turn 2 'D' record encoding is strictly shorter than 'R'-only EDG2.
	knownD := newLRU(64 << 20)
	recD := newLRU(defaultRecipeBytes)
	t1D, _ := encodeFrame2(turn1, knownD, recD, compressOff, edg2Options{})
	knownD.settle(t1D.litHashes, true)
	t2WithD, _ := encodeFrame2(turn2, knownD, recD, compressOff, edg2Options{})

	knownR := newLRU(64 << 20)
	t1R, _ := encodeFrame2(turn1, knownR, nil, compressOff, edg2Options{})
	knownR.settle(t1R.litHashes, true)
	t2OnlyR, _ := encodeFrame2(turn2, knownR, nil, compressOff, edg2Options{})
	if len(t2WithD.frame) >= len(t2OnlyR.frame) {
		t.Fatalf("turn 2 with 'D' (%d B) must be shorter than 'R'-only (%d B)", len(t2WithD.frame), len(t2OnlyR.frame))
	}

	// Compare Turn 3 & Turn 4 wire frame sizes against an EDG1 encoder on the same turns.
	edg1Known := newLRU(64 << 20)
	e1, _ := encodeFrame(turn1, edg1Known, compressAuto)
	edg1Known.settle(e1.litHashes, true)
	e2, _ := encodeFrame(turn2, edg1Known, compressAuto)
	edg1Known.settle(e2.litHashes, true)
	e3, _ := encodeFrame(turn3, edg1Known, compressAuto)
	edg1Known.settle(e3.litHashes, true)
	e4, _ := encodeFrame(turn3, edg1Known, compressAuto)

	t.Logf("turn 3 frame size: edg1=%d B vs edg2=%d B (%.1fx smaller), tags3=%+v",
		len(e3.frame), len(got[2].frame), float64(len(e3.frame))/float64(len(got[2].frame)), tags3)
	t.Logf("turn 4 (all cached) frame size: edg1=%d B vs edg2=%d B (%.1fx smaller), tags4=%+v",
		len(e4.frame), len(got[3].frame), float64(len(e4.frame))/float64(len(got[3].frame)), tags4)
	if len(got[2].frame) >= len(e3.frame)/3 {
		t.Fatalf("turn 3 edg2 frame (%d B) not far smaller than edg1 (%d B)", len(got[2].frame), len(e3.frame))
	}
	if len(got[3].frame) >= len(e4.frame)/10 {
		t.Fatalf("turn 4 edg2 frame (%d B) not >=10x smaller than edg1 (%d B)", len(got[3].frame), len(e4.frame))
	}
	if c.enc.snapshot()["retries"].(int64) != 0 {
		t.Fatalf("unexpected retries: %v", c.enc.snapshot())
	}
}

// TestCrossVersionRollingCompatibility tests rolling upgrades in both directions:
// EDG1 encoder <-> EDG2 decoder, and EDG2 encoder <-> legacy EDG1-only decoder.
func TestCrossVersionRollingCompatibility(t *testing.T) {
	t.Run("EDG1_encoder_to_EDG2_decoder", func(t *testing.T) {
		c := newChain(t, 64<<20) // unprobed -> edg2OK is false (acts like legacy EDG1 encoder)
		if c.enc.edg2OK.Load() {
			t.Fatal("unprobed encoder should default to EDG1")
		}
		imgs := []string{image(250 << 10), image(250 << 10)}
		body1 := conversation(1, imgs)
		body2 := conversation(2, imgs)
		c.post(t, body1)
		c.post(t, body2)

		// Evict one chunk from EDG2 decoder cache; verify 409 sends 32B EDG1 hash and recovers.
		pieces := chunks(body2)
		c.dec.cache.remove(sha16(pieces[len(pieces)/2]))

		var conflictBodyLen atomic.Int64
		var sawVer atomic.Value
		c.decSrv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sawVer.Store(r.Header.Get(hdrFrame))
			rec := httptest.NewRecorder()
			c.dec.ServeHTTP(rec, r)
			if rec.Code == http.StatusConflict {
				conflictBodyLen.Store(int64(rec.Body.Len()))
			}
			for k, vs := range rec.Header() {
				w.Header()[k] = vs
			}
			w.WriteHeader(rec.Code)
			w.Write(rec.Body.Bytes())
		})

		c.post(t, body2)
		if got := conflictBodyLen.Load(); got != int64(len(digest{})) {
			t.Fatalf("EDG1 409 body length = %d, want 32", got)
		}
		if v, _ := sawVer.Load().(string); v != "1" {
			t.Fatalf("expected X-Edge-Dedup: 1, got %q", v)
		}
		if c.enc.snapshot()["retries"].(int64) != 1 {
			t.Fatalf("expected 1 retry, got %v", c.enc.snapshot())
		}
	})

	t.Run("EDG2_encoder_to_legacy_EDG1_decoder", func(t *testing.T) {
		c := &chain{origin: &origin{}}
		c.origSrv = httptest.NewServer(c.origin)
		c.dec = newDecoder(direct(t, c.origSrv.URL), 64<<20, 64<<20)

		// Wrap decoder to strip X-Edge-Dedup-Frames on /health (old EDG1 decoder)
		// and assert that no EDG2 request is ever sent while unadvertised.
		var advertiseEDG2 atomic.Bool
		var lastFrameVer atomic.Value
		c.decSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hostname(r.Host) == dedupHost && r.URL.Path == "/health" {
				rec := httptest.NewRecorder()
				c.dec.ServeHTTP(rec, r)
				for k, vs := range rec.Header() {
					if !advertiseEDG2.Load() && http.CanonicalHeaderKey(k) == http.CanonicalHeaderKey(hdrFrames) {
						continue
					}
					w.Header()[k] = vs
				}
				w.WriteHeader(rec.Code)
				return
			}
			ver := r.Header.Get(hdrFrame)
			lastFrameVer.Store(ver)
			if !advertiseEDG2.Load() && ver == "2" {
				http.Error(w, "legacy decoder does not support EDG2", http.StatusBadRequest)
				return
			}
			c.dec.ServeHTTP(w, r)
		}))
		c.enc = newEncoder(direct(t, c.decSrv.URL), 56<<20, 64<<20)
		c.encSrv = httptest.NewServer(c.enc)
		t.Cleanup(func() { c.encSrv.Close(); c.decSrv.Close(); c.origSrv.Close() })

		// Probe legacy decoder: must auto-downgrade to EDG1.
		c.enc.probe(context.Background(), mustURL(t, c.decSrv.URL))
		if !c.enc.healthy() || c.enc.edg2OK.Load() {
			t.Fatalf("expected healthy=true edg2OK=false, got healthy=%v edg2OK=%v", c.enc.healthy(), c.enc.edg2OK.Load())
		}
		if ok, _ := c.enc.snapshot()["edg2_ok"].(bool); ok {
			t.Fatalf("snapshot should report edg2_ok=false: %v", c.enc.snapshot())
		}

		body := conversation(2, []string{image(200 << 10), image(200 << 10)})
		c.post(t, body)
		c.post(t, body)
		if v, _ := lastFrameVer.Load().(string); v != "1" {
			t.Fatalf("sent frame version %q to legacy decoder, want 1", v)
		}

		// Upgrade decoder to advertise edg2 -> probe switches encoder to EDG2.
		advertiseEDG2.Store(true)
		c.enc.probe(context.Background(), mustURL(t, c.decSrv.URL))
		if !c.enc.edg2OK.Load() {
			t.Fatal("probe did not enable EDG2 after decoder upgrade")
		}
		c.post(t, body)
		if v, _ := lastFrameVer.Load().(string); v != "2" {
			t.Fatalf("sent frame version %q after upgrade, want 2", v)
		}

		// Downgrade decoder again -> probe switches back to EDG1 cleanly.
		advertiseEDG2.Store(false)
		c.enc.probe(context.Background(), mustURL(t, c.decSrv.URL))
		if c.enc.edg2OK.Load() {
			t.Fatal("probe did not downgrade to EDG1 when header disappeared")
		}
		c.post(t, body)
		if v, _ := lastFrameVer.Load().(string); v != "1" {
			t.Fatalf("sent frame version %q after downgrade, want 1", v)
		}
	})
}

// TestEDG2ConcurrentH2OutOfOrderSafety verifies over a real HTTP/2 (h2c) chain
// that while Frame A ('D') is in flight (unsettled), concurrent Frame B never
// emits 'M'; once Frame A completes, Frame C emits 'M'.
func TestEDG2ConcurrentH2OutOfOrderSafety(t *testing.T) {
	c := newReverseChain(t)
	if !c.enc.useH2.Load() || !c.enc.edg2OK.Load() {
		t.Fatalf("expected h2c + EDG2 negotiated, got h2=%v edg2=%v", c.enc.useH2.Load(), c.enc.edg2OK.Load())
	}

	// Wrap decoder handler via a switchable hook.
	body := prose(800 << 10)
	// Turn 1: populate chunk cache.
	if status, _ := c.post(t, "a.example", body); status != 200 {
		t.Fatalf("turn 1 status %d", status)
	}

	// Hook origin so Frame A pauses AFTER decoder decoded 'D' but BEFORE the
	// HTTP response returns to the encoder (so Frame A has not settled yet!).
	frameAStarted := make(chan struct{})
	releaseFrameA := make(chan struct{})
	var originCalls atomic.Int32
	origSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if originCalls.Add(1) == 1 {
			close(frameAStarted)
			<-releaseFrameA
		}
		fmt.Fprintf(w, "ok %d", len(b))
	}))
	defer origSrv.Close()
	writeRoutes(t, c.routes, "a.example "+origSrv.URL+"\n")
	if err := c.dec.routes.load(c.routes); err != nil {
		t.Fatal(err)
	}

	// Capture frames sent by encoder over h2c by wrapping enc.h2 transport.
	var mu sync.Mutex
	var wireTags []edg2TagCounts
	baseH2 := c.enc.h2
	c.enc.h2 = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get(hdrFrame) == "2" {
			raw, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
			tags := inspectEDG2Tags(t, raw)
			mu.Lock()
			wireTags = append(wireTags, tags)
			mu.Unlock()
			req.Body = io.NopCloser(bytes.NewReader(raw))
		}
		return baseH2.RoundTrip(req)
	})

	// Launch Frame A (defines 'D'); wait until it has reached the origin (still unsettled).
	errA := make(chan error, 1)
	go func() {
		status, _ := c.post(t, "a.example", body)
		if status != 200 {
			errA <- fmt.Errorf("frame A status %d", status)
			return
		}
		errA <- nil
	}()
	<-frameAStarted

	// Launch concurrent Frame B while Frame A is still in flight.
	if status, _ := c.post(t, "a.example", body); status != 200 {
		t.Fatalf("frame B status %d", status)
	}

	// Release Frame A and wait for it to finish & settle.
	close(releaseFrameA)
	if err := <-errA; err != nil {
		t.Fatal(err)
	}

	// Now send Frame C: must use 'M'.
	if status, _ := c.post(t, "a.example", body); status != 200 {
		t.Fatalf("frame C status %d", status)
	}

	mu.Lock()
	got := append([]edg2TagCounts(nil), wireTags...)
	mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("captured %d EDG2 frames, want 3: %+v", len(got), got)
	}
	// Frame A and Frame B must both send 'D' and zero 'M'.
	if got[0].D == 0 || got[0].M != 0 {
		t.Fatalf("frame A tags = %+v, want D>0 M=0", got[0])
	}
	if got[1].D == 0 || got[1].M != 0 {
		t.Fatalf("concurrent frame B tags = %+v, want D>0 M=0", got[1])
	}
	// Frame C must send 'M' and zero 'D'.
	if got[2].M == 0 || got[2].D != 0 {
		t.Fatalf("frame C tags = %+v, want D=0 M>0", got[2])
	}
}

// TestEDG2MacroRefreshesUnderlyingChunkLRU verifies that repeatedly hitting a
// recipe via 'M' refreshes every underlying chunk in d.cache so they are NOT
// evicted while new filler chunks churn through the cache.
func TestEDG2MacroRefreshesUnderlyingChunkLRU(t *testing.T) {
	const cacheCap = 512 << 10
	cache := newLRU(cacheCap)
	decRecipes := newRecipeLRU(defaultRecipeBytes)
	known := newLRU(64 << 20)
	encRecipes := newLRU(defaultRecipeBytes)
	opts := edg2Options{zstdWindow: frontEDG2Window, zstdLevel: zstd.SpeedFastest}

	// Early body (~160 KiB, ~16 chunks, < 1/3 of cacheCap) that will stay hot via 'M'.
	early := prose(160 << 10)
	earlyPieces := chunks(early)

	// Turn 1: cache early chunks.
	t1, err := encodeFrame2(early, known, encRecipes, compressAuto, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got, mc, mr, err := decodeFrame2(t1.frame, len(early), cache, decRecipes); err != nil || len(mc) != 0 || len(mr) != 0 || !bytes.Equal(got, early) {
		t.Fatalf("turn 1 decode: err=%v mc=%d mr=%d", err, len(mc), len(mr))
	}
	known.settle(t1.litHashes, true)
	encRecipes.settle(t1.recipeHashes, true)

	// Turn 2: define recipe(s) for early chunks.
	t2, err := encodeFrame2(early, known, encRecipes, compressAuto, opts)
	if err != nil {
		t.Fatal(err)
	}
	if t2.recipesDefined == 0 {
		t.Fatalf("turn 2 defined 0 recipes for %d chunks", len(earlyPieces))
	}
	if got, mc, mr, err := decodeFrame2(t2.frame, len(early), cache, decRecipes); err != nil || len(mc) != 0 || len(mr) != 0 || !bytes.Equal(got, early) {
		t.Fatalf("turn 2 decode: err=%v mc=%d mr=%d", err, len(mc), len(mr))
	}
	known.settle(t2.litHashes, true)
	encRecipes.settle(t2.recipeHashes, true)

	// Insert one cold body once (never touched again) to confirm eviction actually occurs.
	cold := []byte(image(80 << 10))
	coldFirstKey := sha16(chunks(cold)[0])
	tc, _ := encodeFrame2(cold, known, encRecipes, compressAuto, opts)
	if _, _, _, err := decodeFrame2(tc.frame, len(cold), cache, decRecipes); err != nil {
		t.Fatal(err)
	}
	known.settle(tc.litHashes, true)

	// Churn >3x cacheCap of fresh filler data while periodically hitting early via 'M'.
	for round := 0; round < 12; round++ {
		filler := []byte(image(120 << 10)) // ~160 KiB base64 per round -> ~1.9 MiB total
		tf, err := encodeFrame2(filler, known, encRecipes, compressAuto, opts)
		if err != nil {
			t.Fatal(err)
		}
		if got, mc, mr, err := decodeFrame2(tf.frame, len(filler), cache, decRecipes); err != nil || len(mc) != 0 || len(mr) != 0 || !bytes.Equal(got, filler) {
			t.Fatalf("filler round %d decode: err=%v mc=%d mr=%d", round, err, len(mc), len(mr))
		}
		known.settle(tf.litHashes, true)

		// Access early via 'M': must hit 100% and refresh underlying chunks in cache.
		tm, err := encodeFrame2(early, known, encRecipes, compressAuto, opts)
		if err != nil {
			t.Fatal(err)
		}
		if tm.recipesUsed == 0 || tm.literals != 0 {
			t.Fatalf("round %d: expected M hit with 0 literals, got used=%d lits=%d", round, tm.recipesUsed, tm.literals)
		}
		got, mc, mr, err := decodeFrame2(tm.frame, len(early), cache, decRecipes)
		if err != nil || len(mc) != 0 || len(mr) != 0 || !bytes.Equal(got, early) {
			t.Fatalf("round %d: early M hit failed (evicted!): err=%v mc=%d mr=%d", round, err, len(mc), len(mr))
		}
	}

	// Confirm the untouched cold chunk really was evicted (cache churn worked),
	// while every single chunk of early is still present in cache.
	if _, ok := cache.get(coldFirstKey); ok {
		t.Fatal("cold chunk was not evicted; test did not apply enough LRU pressure")
	}
	for i, p := range earlyPieces {
		if _, ok := cache.get(sha16(p)); !ok {
			t.Fatalf("early chunk %d was evicted despite continuous 'M' hits", i)
		}
	}
}

// TestEDG2ConflictRecovery tests both EDG2 409 single-reframe recovery loops:
// (a) recipe-only eviction -> 409 'M' -> reframe sends only 'D' (0 literals);
// (b) single underlying chunk eviction while recipe remains -> 409 'C'+'M' ->
// decoder evicts broken recipe -> reframe sends only that 1 literal chunk.
func TestEDG2ConflictRecovery(t *testing.T) {
	type observed struct {
		reqFrame   []byte
		statusCode int
		respBody   []byte
		missingHdr string
	}

	setupWarmM := func(t *testing.T) (*chain, []byte) {
		t.Helper()
		c := newEDG2Chain(t, 64<<20)
		body := prose(600 << 10)
		// Turn 1: populate chunks.
		c.post(t, body)
		// Turn 2: define recipes ('D').
		c.post(t, body)
		// Turn 3: verify 'M' works cleanly before fault injection.
		c.post(t, body)
		if entries, _ := c.dec.recipes.stats(); entries == 0 {
			t.Fatal("expected decoder recipes to be populated")
		}
		return c, body
	}

	installSpy := func(c *chain) *[]observed {
		var mu sync.Mutex
		var obs []observed
		c.decSrv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(raw))
			r.ContentLength = int64(len(raw))
			rec := httptest.NewRecorder()
			c.dec.ServeHTTP(rec, r)
			mu.Lock()
			obs = append(obs, observed{
				reqFrame:   raw,
				statusCode: rec.Code,
				respBody:   append([]byte(nil), rec.Body.Bytes()...),
				missingHdr: rec.Header().Get(hdrMissing),
			})
			mu.Unlock()
			for k, vs := range rec.Header() {
				w.Header()[k] = vs
			}
			w.WriteHeader(rec.Code)
			w.Write(rec.Body.Bytes())
		})
		return &obs
	}

	t.Run("RecipeEvictedOnly", func(t *testing.T) {
		c, body := setupWarmM(t)
		// Evict all recipes from decoder while keeping all chunks in d.cache.
		c.dec.recipes.reset()
		obs := installSpy(c)

		c.post(t, body)

		if len(*obs) != 2 {
			t.Fatalf("expected 2 attempts (409 + reframe), got %d", len(*obs))
		}
		first, second := (*obs)[0], (*obs)[1]
		if first.statusCode != http.StatusConflict || second.statusCode != http.StatusOK {
			t.Fatalf("statuses = [%d, %d], want [409, 200]", first.statusCode, second.statusCode)
		}
		// 409 body must contain only 'M' (17B) entries and zero 'C' entries.
		const entrySize = 1 + len(digest16{})
		if len(first.respBody) == 0 || len(first.respBody)%entrySize != 0 {
			t.Fatalf("unexpected 409 body len %d (want non-zero multiple of %d)", len(first.respBody), entrySize)
		}
		var mCount, cCount int
		for i := 0; i < len(first.respBody); i += entrySize {
			switch first.respBody[i] {
			case 'M':
				mCount++
			case 'C':
				cCount++
			default:
				t.Fatalf("unexpected 409 tag %q", first.respBody[i])
			}
		}
		if mCount == 0 || cCount != 0 {
			t.Fatalf("409 missing entries: M=%d C=%d, want M>0 C=0", mCount, cCount)
		}

		// Reframed attempt must send 'D' with ZERO literal chunks ('L' == 0).
		tags2 := inspectEDG2Tags(t, second.reqFrame)
		if tags2.L != 0 || tags2.D == 0 {
			t.Fatalf("reframed tags = %+v, want L=0 D>0 (zero payload retransmission)", tags2)
		}
		if c.enc.snapshot()["retries"].(int64) != 1 {
			t.Fatalf("retries = %v, want 1", c.enc.snapshot()["retries"])
		}

		// Subsequent request hits 'M' cleanly with 0 additional retries.
		*obs = nil
		c.post(t, body)
		if len(*obs) != 1 || (*obs)[0].statusCode != http.StatusOK {
			t.Fatalf("post-recovery request: %d attempts", len(*obs))
		}
		if tags3 := inspectEDG2Tags(t, (*obs)[0].reqFrame); tags3.M == 0 || tags3.D != 0 || tags3.L != 0 {
			t.Fatalf("post-recovery tags = %+v, want M>0 D=0 L=0", tags3)
		}
	})

	t.Run("UnderlyingChunkEvictedWhileRecipeKept", func(t *testing.T) {
		c, body := setupWarmM(t)
		pieces := chunks(body)
		// Pick a chunk in the middle (guaranteed to belong to a recipe) and evict it from d.cache,
		// while keeping d.recipes intact!
		victimKey := sha16(pieces[len(pieces)/2])
		c.dec.cache.remove(victimKey)
		recipesBefore, _ := c.dec.recipes.stats()

		obs := installSpy(c)
		c.post(t, body)

		if len(*obs) != 2 {
			t.Fatalf("expected 2 attempts (409 + reframe), got %d", len(*obs))
		}
		first, second := (*obs)[0], (*obs)[1]
		if first.statusCode != http.StatusConflict || second.statusCode != http.StatusOK {
			t.Fatalf("statuses = [%d, %d], want [409, 200]", first.statusCode, second.statusCode)
		}
		// 409 body must report BOTH 'C' (victimKey) and 'M' (its recipe).
		const entrySize = 1 + len(digest16{})
		if len(first.respBody) != 2*entrySize || first.missingHdr != "2" {
			t.Fatalf("409 body len=%d hdrMissing=%q, want len=%d hdrMissing=2",
				len(first.respBody), first.missingHdr, 2*entrySize)
		}
		var sawC, sawM bool
		for i := 0; i < len(first.respBody); i += entrySize {
			var key digest16
			copy(key[:], first.respBody[i+1:])
			switch first.respBody[i] {
			case 'C':
				if key != victimKey {
					t.Fatalf("409 'C' key mismatch")
				}
				sawC = true
			case 'M':
				sawM = true
			default:
				t.Fatalf("unexpected 409 tag %q", first.respBody[i])
			}
		}
		if !sawC || !sawM {
			t.Fatalf("409 missing flags sawC=%v sawM=%v, want both true", sawC, sawM)
		}

		// Reframed attempt must send ONLY that 1 missing chunk as a literal ('L' == 1).
		tags2 := inspectEDG2Tags(t, second.reqFrame)
		if tags2.L != 1 {
			t.Fatalf("reframed tags = %+v, want L=1 (only the single evicted chunk)", tags2)
		}
		if len(second.reqFrame) >= len(body)/4 {
			t.Fatalf("reframed frame too large: %d B for %d B body", len(second.reqFrame), len(body))
		}
		if c.enc.snapshot()["retries"].(int64) != 1 {
			t.Fatalf("retries = %v, want 1", c.enc.snapshot()["retries"])
		}

		// Next request succeeds in 1 attempt with 0 retries (broken recipe was removed
		// from both decoder and encoder, then redefined cleanly).
		*obs = nil
		c.post(t, body)
		if len(*obs) != 1 || (*obs)[0].statusCode != http.StatusOK {
			t.Fatalf("post-recovery request failed: %d attempts", len(*obs))
		}
		if c.enc.snapshot()["retries"].(int64) != 1 {
			t.Fatalf("unexpected extra retry after recovery: %v", c.enc.snapshot())
		}
		recipesAfter, _ := c.dec.recipes.stats()
		if recipesAfter < recipesBefore {
			t.Fatalf("decoder recipes shrunk from %d to %d after recovery", recipesBefore, recipesAfter)
		}
	})
}

func TestDecoderRejectsUnknownFrameVersion(t *testing.T) {
	c := newEDG2Chain(t, 64<<20)
	req, _ := http.NewRequest(http.MethodPost, c.decSrv.URL+"/v1/responses", bytes.NewReader([]byte("EDG3-binary-payload")))
	req.Header.Set(hdrFrame, "3")
	req.Header.Set(hdrLen, "4096")
	req.Header.Set(hdrEpoch, c.dec.epoch)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("status = %d, want 409", resp.StatusCode)
	}
	if got := resp.Header.Get(hdrMissing); got != "0" {
		t.Fatalf("%s = %q, want 0", hdrMissing, got)
	}
	if got := resp.Header.Get(hdrEpoch); got != c.dec.epoch {
		t.Fatalf("%s = %q, want %q", hdrEpoch, got, c.dec.epoch)
	}
	c.origin.mu.Lock()
	originCount := len(c.origin.bodies)
	c.origin.mu.Unlock()
	if originCount != 0 {
		t.Fatalf("unknown frame version reached origin %d times, want 0", originCount)
	}

	// Plain requests (empty X-Edge-Dedup) still pass through and strip all internal headers.
	plainReq, _ := http.NewRequest(http.MethodPost, c.decSrv.URL+"/v1/responses", bytes.NewReader([]byte("plain-body")))
	plainReq.Header.Set(hdrLen, "99")
	plainReq.Header.Set(hdrEpoch, "stray")
	plainReq.Header.Set(hdrCoding, "zstd")
	plainResp, err := http.DefaultClient.Do(plainReq)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, plainResp.Body)
	plainResp.Body.Close()
	if plainResp.StatusCode != http.StatusOK {
		t.Fatalf("plain status = %d, want 200", plainResp.StatusCode)
	}
	c.origin.mu.Lock()
	lastHdr := c.origin.hdrs[len(c.origin.hdrs)-1]
	c.origin.mu.Unlock()
	for _, h := range []string{hdrFrame, hdrLen, hdrEpoch, hdrCoding} {
		if v := lastHdr.Get(h); v != "" {
			t.Fatalf("plain passthrough leaked internal header %s=%q to origin", h, v)
		}
	}
}

func TestEDG2DowngradesToEDG1OnNewEpochBeforeProbe(t *testing.T) {
	c := newEDG2Chain(t, 64<<20)
	if !c.enc.edg2OK.Load() || !c.enc.zstdOK.Load() {
		t.Fatalf("expected edg2OK=true zstdOK=true after probe, got edg2=%v zstd=%v",
			c.enc.edg2OK.Load(), c.enc.zstdOK.Load())
	}

	// Roll back decoder to a fresh legacy EDG1-only instance (new epoch) without
	// waiting for the next /health probe.
	legacy := newDecoder(direct(t, c.origSrv.URL), 64<<20, 64<<20)
	var lastFrameVer atomic.Value
	c.decSrv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ver := r.Header.Get(hdrFrame); ver != "" {
			lastFrameVer.Store(ver)
			if ver != "1" {
				http.Error(w, "legacy EDG1 decoder rejects non-1 frame", http.StatusBadRequest)
				return
			}
		}
		legacy.ServeHTTP(w, r)
	})

	// A normal business response carries the new epoch; ModifyResponse calls learnEpoch.
	c.get(t, "/v1/models")
	if c.enc.edg2OK.Load() || c.enc.zstdOK.Load() {
		t.Fatalf("new epoch on normal response did not clear capabilities: edg2=%v zstd=%v",
			c.enc.edg2OK.Load(), c.enc.zstdOK.Load())
	}
	if resets := c.enc.snapshot()["resets"].(int64); resets != 1 {
		t.Fatalf("resets = %d, want 1", resets)
	}

	// Subsequent POST before /health must safely downgrade to EDG1.
	body := conversation(1, []string{image(200 << 10)})
	c.post(t, body)
	if v, _ := lastFrameVer.Load().(string); v != "1" {
		t.Fatalf("sent X-Edge-Dedup=%q after epoch change, want 1", v)
	}

	// Probing a brand-new EDG2 decoder (another new epoch) must NOT wipe the
	// freshly probed edg2OK/zstdOK flags.
	upgraded := newDecoder(direct(t, c.origSrv.URL), 64<<20, 64<<20)
	c.decSrv.Config.Handler = upgraded
	c.enc.probe(context.Background(), mustURL(t, c.decSrv.URL))
	if !c.enc.edg2OK.Load() || !c.enc.zstdOK.Load() {
		t.Fatalf("probe of new EDG2 decoder lost capabilities: edg2=%v zstd=%v",
			c.enc.edg2OK.Load(), c.enc.zstdOK.Load())
	}
}
