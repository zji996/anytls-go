package main

import (
	"bufio"
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// prose is compressible text standing in for tool output and messages.
func prose(n int) []byte {
	words := strings.Fields("the model returned a diff for main.go with tests and a summary of the failing check " +
		"func return err nil if for range string int byte context request response stream token")
	r := rand.New(rand.NewPCG(1, 2))
	var b bytes.Buffer
	for b.Len() < n {
		b.WriteString(words[r.IntN(len(words))])
		b.WriteByte(' ')
	}
	return b.Bytes()[:n]
}

// mixedTextBase64 builds a realistic mixed JSON + random base64 screenshot payload.
func mixedTextBase64(textBytes, rawImgBytes int) []byte {
	var b bytes.Buffer
	b.Grow(textBytes + rawImgBytes*4/3 + 256)
	b.WriteString(`{"model":"claude-sonnet","messages":[{"role":"user","content":[{"type":"text","text":"`)
	b.Write(prose(textBytes))
	b.WriteString(`"},{"type":"image","data":"`)
	b.WriteString(image(rawImgBytes))
	b.WriteString(`"}]}]}`)
	return b.Bytes()
}

var modes = []struct {
	name string
	mode compression
}{{"auto", compressAuto}, {"huffman", compressHuffman}, {"off", compressOff}}

type edg2TagCounts struct {
	L, R, D, M, E int
}

// inspectEDG2Tags decompresses an EDG2 frame and counts each record tag.
func inspectEDG2Tags(t *testing.T, frame []byte) edg2TagCounts {
	t.Helper()
	if len(frame) < len(frameMagic2)+1 || string(frame[:len(frameMagic2)]) != frameMagic2 {
		t.Fatalf("not an EDG2 frame (len=%d)", len(frame))
	}
	payload := frame[len(frameMagic2)+1:]
	var src io.Reader
	switch frame[len(frameMagic2)] {
	case edg2CompRaw:
		src = bytes.NewReader(payload)
	case edg2CompZstd:
		dec, err := zstd.NewReader(bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("zstd.NewReader: %v", err)
		}
		defer dec.Close()
		src = dec
	default:
		t.Fatalf("unknown EDG2 compression flag %d", frame[len(frameMagic2)])
	}
	r := bufio.NewReader(src)
	var counts edg2TagCounts
	for {
		tag, err := r.ReadByte()
		if err != nil {
			t.Fatalf("read tag: %v", err)
		}
		switch tag {
		case 'E':
			counts.E++
			return counts
		case 'L':
			counts.L++
			n, err := binary.ReadUvarint(r)
			if err != nil {
				t.Fatalf("read L len: %v", err)
			}
			if _, err := io.CopyN(io.Discard, r, int64(n)); err != nil {
				t.Fatalf("skip L body: %v", err)
			}
		case 'R':
			counts.R++
			if _, err := io.CopyN(io.Discard, r, int64(len(digest16{}))); err != nil {
				t.Fatalf("skip R: %v", err)
			}
		case 'D':
			counts.D++
			k, err := binary.ReadUvarint(r)
			if err != nil {
				t.Fatalf("read D count: %v", err)
			}
			if _, err := io.CopyN(io.Discard, r, int64(k)*int64(len(digest16{}))); err != nil {
				t.Fatalf("skip D hashes: %v", err)
			}
		case 'M':
			counts.M++
			if _, err := io.CopyN(io.Discard, r, int64(len(digest16{}))); err != nil {
				t.Fatalf("skip M: %v", err)
			}
		default:
			t.Fatalf("unknown tag %q", tag)
		}
	}
}

// BenchmarkEncode compares pooled EDG1 and EDG2 across cached-16, new-text,
// and mixed-text-base64 workloads, reporting compression ratio via b.ReportMetric.
func BenchmarkEncode(b *testing.B) {
	edg2Opts := edg2Options{zstdWindow: encodeEDG2Window, zstdLevel: zstd.SpeedDefault}

	// cached-16: 16-turn conversation (~4 MiB) with all chunks & recipes held.
	b.Run("cached-16", func(b *testing.B) {
		imgs := make([]string, 16)
		for i := range imgs {
			imgs[i] = image(180 << 10)
		}
		body := conversation(16, imgs)

		b.Run("edg1", func(b *testing.B) {
			known := newLRU(64 << 20)
			first, err := encodeFrame(body, known, compressAuto)
			if err != nil {
				b.Fatal(err)
			}
			known.settle(first.litHashes, true)
			b.SetBytes(int64(len(body)))
			var frame int
			for b.Loop() {
				res, err := encodeFrame(body, known, compressAuto)
				if err != nil {
					b.Fatal(err)
				}
				frame = len(res.frame)
			}
			b.ReportMetric(float64(len(body))/float64(frame), "ratio")
			b.ReportMetric(float64(frame), "frame_B")
		})

		b.Run("edg2", func(b *testing.B) {
			known := newLRU(64 << 20)
			recipes := newLRU(defaultRecipeBytes)
			// Turn 1: cache chunks.
			t1, err := encodeFrame2(body, known, recipes, compressAuto, edg2Opts)
			if err != nil {
				b.Fatal(err)
			}
			known.settle(t1.litHashes, true)
			recipes.settle(t1.recipeHashes, true)
			// Turn 2: define recipes.
			t2, err := encodeFrame2(body, known, recipes, compressAuto, edg2Opts)
			if err != nil {
				b.Fatal(err)
			}
			known.settle(t2.litHashes, true)
			recipes.settle(t2.recipeHashes, true)

			b.SetBytes(int64(len(body)))
			var frame int
			for b.Loop() {
				res, err := encodeFrame2(body, known, recipes, compressAuto, edg2Opts)
				if err != nil {
					b.Fatal(err)
				}
				frame = len(res.frame)
			}
			b.ReportMetric(float64(len(body))/float64(frame), "ratio")
			b.ReportMetric(float64(frame), "frame_B")
		})
	})

	freshInputs := []struct {
		name string
		body []byte
	}{
		{"new-text", prose(4 << 20)},
		{"mixed-text-base64", mixedTextBase64(1<<20, 1500<<10)},
	}
	for _, in := range freshInputs {
		b.Run(in.name, func(b *testing.B) {
			b.Run("edg1", func(b *testing.B) {
				b.SetBytes(int64(len(in.body)))
				var frame int
				for b.Loop() {
					res, err := encodeFrame(in.body, newLRU(64<<20), compressAuto)
					if err != nil {
						b.Fatal(err)
					}
					frame = len(res.frame)
				}
				b.ReportMetric(float64(len(in.body))/float64(frame), "ratio")
				b.ReportMetric(float64(frame), "frame_B")
			})
			b.Run("edg2", func(b *testing.B) {
				b.SetBytes(int64(len(in.body)))
				var frame int
				for b.Loop() {
					res, err := encodeFrame2(in.body, newLRU(64<<20), newLRU(defaultRecipeBytes), compressAuto, edg2Opts)
					if err != nil {
						b.Fatal(err)
					}
					frame = len(res.frame)
				}
				b.ReportMetric(float64(len(in.body))/float64(frame), "ratio")
				b.ReportMetric(float64(frame), "frame_B")
			})
		})
	}
}

func TestFrameModesRoundTrip(t *testing.T) {
	inputs := map[string][]byte{"base64": []byte(image(400 << 10)), "text": prose(400 << 10)}
	for name, body := range inputs {
		for _, m := range modes {
			res, err := encodeFrame(body, newLRU(64<<20), m.mode)
			if err != nil {
				t.Fatal(err)
			}
			got, missing, err := decodeFrame(res.frame, len(body), newLRU(64<<20))
			if err != nil || len(missing) != 0 || !bytes.Equal(got, body) {
				t.Fatalf("%s/%s: err %v, missing %d", name, m.name, err, len(missing))
			}
			ratio := float64(len(body)) / float64(len(res.frame))
			if m.mode != compressOff && ratio < 1.25 {
				t.Errorf("%s/%s: ratio %.2f", name, m.name, ratio)
			}
			if m.mode == compressOff && ratio > 1.01 {
				t.Errorf("%s/off compressed: ratio %.2f", name, ratio)
			}
		}
	}
}

func TestEDG2ModesRoundTrip(t *testing.T) {
	inputs := map[string][]byte{
		"base64": []byte(image(400 << 10)),
		"text":   prose(400 << 10),
		"mixed":  mixedTextBase64(200<<10, 400<<10),
	}
	for name, body := range inputs {
		for _, m := range modes {
			res, err := encodeFrame2(body, newLRU(64<<20), newLRU(defaultRecipeBytes), m.mode, edg2Options{
				zstdWindow: frontEDG2Window,
				zstdLevel:  zstd.SpeedFastest,
			})
			if err != nil {
				t.Fatal(err)
			}
			got, mc, mr, err := decodeFrame2(res.frame, len(body), newLRU(64<<20), newRecipeLRU(defaultRecipeBytes))
			if err != nil || len(mc) != 0 || len(mr) != 0 || !bytes.Equal(got, body) {
				t.Fatalf("edg2 %s/%s: err %v, missing chunks %d recipes %d", name, m.name, err, len(mc), len(mr))
			}
			ratio := float64(len(body)) / float64(len(res.frame))
			if m.mode != compressOff && ratio < 1.25 {
				t.Errorf("edg2 %s/%s: ratio %.2f (want >= 1.25; AllLitEntropy broken?)", name, m.name, ratio)
			}
			if m.mode == compressOff && ratio > 1.01 {
				t.Errorf("edg2 %s/off compressed: ratio %.2f", name, ratio)
			}
		}
	}
}

// TestEDG2MixedFrameBeatsEDG1 verifies that EDG2 (zstd + AllLitEntropyCompression)
// avoids EDG1's mixed-frame BestSpeed/HuffmanOnly dilemma, compresses pure
// base64 near the 1.33x Shannon limit, and restores exact bytes.
func TestEDG2MixedFrameBeatsEDG1(t *testing.T) {
	// Build a realistic mixed JSON + base64 frame where JSON code/logs wrap a
	// screenshot (flushing deflate's 32 KiB window, while zstd's 512 KiB / 2 MiB
	// window matches across the screenshot and huff0 compresses the base64).
	buildLongRangeMixed := func() []byte {
		// Unique JSON lines with high vocabulary diversity (> 32 KiB) followed
		// by a random base64 screenshot and a slightly edited version of the
		// same JSON log (simulating a diff / follow-up tool call).
		var part bytes.Buffer
		for i := 0; i < 4000; i++ {
			fmt.Fprintf(&part, `{"id":"req-%06d","file":"pkg/service/handler_%03d.go","msg":"processing request batch %d with status ok"},`+"\n", i, i%251, i)
		}
		textA := part.Bytes()
		// Perturb every line slightly so chunks differ (no CDC dedup) yet LZ77 matches across >32 KiB.
		textB := bytes.ReplaceAll(textA, []byte(`"status ok"`), []byte(`"status ok v2"`))
		var b bytes.Buffer
		b.WriteString(`{"messages":[{"role":"user","content":"`)
		b.Write(textA)
		b.WriteString(`"},{"role":"user","image":"`)
		b.WriteString(image(200 << 10))
		b.WriteString(`"},{"role":"assistant","content":"`)
		b.Write(textB)
		b.WriteString(`"}]}`)
		return b.Bytes()
	}

	cases := []struct {
		name        string
		body        []byte
		minGainPct  float64 // minimum % smaller than EDG1
	}{
		// Long-range JSON + screenshot + JSON: EDG2's larger zstd window + AllLitEntropy
		// cuts the JSON portion by >50% and overall frame size by ~10%+ even on Go 1.25
		// (and even more on Go 1.27 where flate.BestSpeed stores base64).
		{"mixed-json-base64-window", buildLongRangeMixed(), 8.0},
		// Simple mixed JSON + large random base64 (note ~600 KiB crypto/rand is an
		// incompressible floor): EDG2 still strictly beats EDG1 in every config.
		{"mixed-text-base64", mixedTextBase64(400<<10, 600<<10), 1.0},
	}
	configs := []struct {
		name string
		opts edg2Options
	}{
		{"front-fastest-512k", edg2Options{zstdWindow: frontEDG2Window, zstdLevel: zstd.SpeedFastest}},
		{"encode-default-2m", edg2Options{zstdWindow: encodeEDG2Window, zstdLevel: zstd.SpeedDefault}},
	}
	for _, tc := range cases {
		edg1, err := encodeFrame(tc.body, newLRU(64<<20), compressAuto)
		if err != nil {
			t.Fatal(err)
		}
		for _, cfg := range configs {
			t.Run(tc.name+"/"+cfg.name, func(t *testing.T) {
				edg2, err := encodeFrame2(tc.body, newLRU(64<<20), newLRU(defaultRecipeBytes), compressAuto, cfg.opts)
				if err != nil {
					t.Fatal(err)
				}
				got, mc, mr, err := decodeFrame2(edg2.frame, len(tc.body), newLRU(64<<20), newRecipeLRU(defaultRecipeBytes))
				if err != nil || len(mc) != 0 || len(mr) != 0 || !bytes.Equal(got, tc.body) {
					t.Fatalf("decode failed: err=%v mc=%d mr=%d equal=%v", err, len(mc), len(mr), bytes.Equal(got, tc.body))
				}
				gainPct := 100 * float64(len(edg1.frame)-len(edg2.frame)) / float64(len(edg1.frame))
				t.Logf("body=%d edg1=%d (%.2fx) edg2=%d (%.2fx, %.1f%% smaller)",
					len(tc.body), len(edg1.frame), float64(len(tc.body))/float64(len(edg1.frame)),
					len(edg2.frame), float64(len(tc.body))/float64(len(edg2.frame)), gainPct)
				if gainPct < tc.minGainPct {
					t.Fatalf("edg2 (%d) gain %.1f%% < %.1f%% over edg1 (%d) on %s",
						len(edg2.frame), gainPct, tc.minGainPct, len(edg1.frame), tc.name)
				}
			})
		}
	}

	// Explicitly verify AllLitEntropyCompression on pure random base64: without
	// it, SpeedFastest/SpeedDefault emit 1.00x raw blocks (~1.00 ratio).
	pureB64 := []byte(image(400 << 10))
	for _, cfg := range configs {
		t.Run("pure-base64/"+cfg.name, func(t *testing.T) {
			edg2, err := encodeFrame2(pureB64, newLRU(64<<20), newLRU(defaultRecipeBytes), compressAuto, cfg.opts)
			if err != nil {
				t.Fatal(err)
			}
			ratio := float64(len(pureB64)) / float64(len(edg2.frame))
			if ratio < 1.30 {
				t.Fatalf("pure base64 ratio %.3f < 1.30 (AllLitEntropyCompression not effective)", ratio)
			}
			got, mc, mr, err := decodeFrame2(edg2.frame, len(pureB64), newLRU(64<<20), newRecipeLRU(defaultRecipeBytes))
			if err != nil || len(mc) != 0 || len(mr) != 0 || !bytes.Equal(got, pureB64) {
				t.Fatalf("decode pure base64 failed: err=%v mc=%d mr=%d", err, len(mc), len(mr))
			}
		})
	}
}

// A chunk is referenced only once a frame carrying it has been read, so a
// frame racing an unanswered one never names chunks the decoder lacks.
func TestUnansweredChunksAreSentAgain(t *testing.T) {
	known := newLRU(64 << 20)
	body := prose(400 << 10)
	first, _ := encodeFrame(body, known, compressAuto)
	second, _ := encodeFrame(body, known, compressAuto)
	if second.refs != 0 || second.literals != first.literals {
		t.Fatalf("second frame referenced %d chunks still in flight", second.refs)
	}
	known.settle(first.litHashes, true)
	// The second frame was lost, but the first was read.
	known.settle(second.litHashes, false)
	third, _ := encodeFrame(body, known, compressAuto)
	if third.literals != 0 {
		t.Fatalf("third frame resent %d held chunks", third.literals)
	}
}

// A recipe ('D') is referenced by 'M' only once a frame defining it has settled,
// so concurrent in-flight HTTP/2 frames never emit 'M' prematurely.
func TestEDG2UnansweredRecipesAreSentAsD(t *testing.T) {
	known := newLRU(64 << 20)
	recipes := newLRU(defaultRecipeBytes)
	body := prose(600 << 10)
	opts := edg2Options{zstdWindow: frontEDG2Window, zstdLevel: zstd.SpeedFastest}

	// Turn 1: settle chunks so they are held.
	t1, err := encodeFrame2(body, known, recipes, compressAuto, opts)
	if err != nil {
		t.Fatal(err)
	}
	known.settle(t1.litHashes, true)
	recipes.settle(t1.recipeHashes, true)

	// Frame A defines recipes ('D') and is still in flight (unsettled).
	frameA, err := encodeFrame2(body, known, recipes, compressAuto, opts)
	if err != nil {
		t.Fatal(err)
	}
	if frameA.recipesDefined == 0 || frameA.recipesUsed != 0 {
		t.Fatalf("frame A: defined=%d used=%d, want defined>0 used=0", frameA.recipesDefined, frameA.recipesUsed)
	}
	// Concurrent Frame B must NOT emit 'M' before Frame A settles.
	frameB, err := encodeFrame2(body, known, recipes, compressAuto, opts)
	if err != nil {
		t.Fatal(err)
	}
	if frameB.recipesUsed != 0 || frameB.recipesDefined != frameA.recipesDefined {
		t.Fatalf("frame B emitted M while A in flight: defined=%d used=%d", frameB.recipesDefined, frameB.recipesUsed)
	}
	if tags := inspectEDG2Tags(t, frameB.frame); tags.M != 0 || tags.D != frameA.recipesDefined {
		t.Fatalf("frame B wire tags = %+v, want D=%d M=0", tags, frameA.recipesDefined)
	}

	// Frame A succeeds; Frame B fails (lost).
	known.settle(frameA.litHashes, true)
	recipes.settle(frameA.recipeHashes, true)
	known.settle(frameB.litHashes, false)
	recipes.settle(frameB.recipeHashes, false)

	// Frame C must now emit 'M'.
	frameC, err := encodeFrame2(body, known, recipes, compressAuto, opts)
	if err != nil {
		t.Fatal(err)
	}
	if frameC.recipesUsed != frameA.recipesDefined || frameC.recipesDefined != 0 {
		t.Fatalf("frame C: defined=%d used=%d, want defined=0 used=%d", frameC.recipesDefined, frameC.recipesUsed, frameA.recipesDefined)
	}
	if tags := inspectEDG2Tags(t, frameC.frame); tags.M != frameA.recipesDefined || tags.D != 0 {
		t.Fatalf("frame C wire tags = %+v, want D=0 M=%d", tags, frameA.recipesDefined)
	}
}

func TestLostFrameForgetsItsChunks(t *testing.T) {
	known := newLRU(64 << 20)
	body := prose(400 << 10)
	first, _ := encodeFrame(body, known, compressAuto)
	known.settle(first.litHashes, false)
	if entries, _ := known.stats(); entries != 0 {
		t.Fatalf("index kept %d chunks of a lost frame", entries)
	}
	// Settling twice, or after an eviction, is harmless.
	known.settle(first.litHashes, false)
}

func TestRepeatWithinFrameIsReferenced(t *testing.T) {
	part := prose(400 << 10)
	body := append(append([]byte{}, part...), part...)
	res, err := encodeFrame(body, newLRU(64<<20), compressOff)
	if err != nil {
		t.Fatal(err)
	}
	if res.refs == 0 {
		t.Fatal("a repeat inside one frame was sent as literals")
	}
	got, missing, err := decodeFrame(res.frame, len(body), newLRU(64<<20))
	if err != nil || len(missing) != 0 || !bytes.Equal(got, body) {
		t.Fatalf("err %v, missing %d", err, len(missing))
	}

	// Same check for EDG2: repeated literals within one frame become 'R' (not recipes).
	res2, err := encodeFrame2(body, newLRU(64<<20), newLRU(defaultRecipeBytes), compressOff, edg2Options{})
	if err != nil {
		t.Fatal(err)
	}
	if res2.refs == 0 || res2.recipesDefined != 0 || res2.recipesUsed != 0 {
		t.Fatalf("edg2 in-frame repeat: refs=%d defined=%d used=%d, want refs>0 defined=0 used=0",
			res2.refs, res2.recipesDefined, res2.recipesUsed)
	}
	got2, mc, mr, err := decodeFrame2(res2.frame, len(body), newLRU(64<<20), newRecipeLRU(defaultRecipeBytes))
	if err != nil || len(mc) != 0 || len(mr) != 0 || !bytes.Equal(got2, body) {
		t.Fatalf("edg2 decode: err=%v mc=%d mr=%d", err, len(mc), len(mr))
	}
}

// The encoder budgets 2x the body: the body itself and the frame. Base64
// makes auto mode deflate twice, which must reuse the frame's buffer.
func TestEncodeAllocatesOneFrame(t *testing.T) {
	body := []byte(image(8 << 20))
	// Warm the pools once so pool creation does not distort the steady-state check.
	if _, err := encodeFrame(body[:64<<10], newLRU(64<<20), compressAuto); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	res, err := encodeFrame(body, newLRU(64<<20), compressAuto)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	ratio := float64(after.TotalAlloc-before.TotalAlloc) / float64(len(body))
	t.Logf("edg1 allocated %.3fx the body for a %.3fx frame", ratio, float64(len(res.frame))/float64(len(body)))
	if ratio > 1.25 {
		t.Fatalf("edg1 encoding allocated %.2fx the body", ratio)
	}

	// Verify the same streaming 2x body memory contract for EDG2.
	opts := edg2Options{zstdWindow: frontEDG2Window, zstdLevel: zstd.SpeedFastest}
	if _, err := encodeFrame2(body[:64<<10], newLRU(64<<20), newLRU(defaultRecipeBytes), compressAuto, opts); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	runtime.ReadMemStats(&before)
	res2, err := encodeFrame2(body, newLRU(64<<20), newLRU(defaultRecipeBytes), compressAuto, opts)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	ratio2 := float64(after.TotalAlloc-before.TotalAlloc) / float64(len(body))
	t.Logf("edg2 allocated %.3fx the body for a %.3fx frame", ratio2, float64(len(res2.frame))/float64(len(body)))
	if ratio2 > 1.25 {
		t.Fatalf("edg2 encoding allocated %.2fx the body", ratio2)
	}
}

func TestParseCompression(t *testing.T) {
	for _, s := range []string{"auto", "huffman", "off"} {
		if _, err := parseCompression(s); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := parseCompression("best"); err == nil {
		t.Fatal(fmt.Errorf("accepted an unknown mode"))
	}
}

func TestDecodeRejectsOverrunAfterMissing(t *testing.T) {
	const want = 4096 // maxChunks = 4096/2048 + 2 = 4

	buildEDG1 := func(t *testing.T, write func(*bytes.Buffer)) []byte {
		t.Helper()
		var raw bytes.Buffer
		write(&raw)
		var out bytes.Buffer
		out.WriteString(frameMagic)
		zw, err := flate.NewWriter(&out, flate.BestSpeed)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := zw.Write(raw.Bytes()); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		return out.Bytes()
	}

	buildEDG2 := func(t *testing.T, write func(*bytes.Buffer)) []byte {
		t.Helper()
		var raw bytes.Buffer
		write(&raw)
		var out bytes.Buffer
		out.WriteString(frameMagic2)
		out.WriteByte(edg2CompZstd)
		enc, err := zstd.NewWriter(&out, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(frontEDG2Window))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := enc.Write(raw.Bytes()); err != nil {
			t.Fatal(err)
		}
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		return out.Bytes()
	}

	writeLit := func(b *bytes.Buffer, n int) {
		var tmp [binary.MaxVarintLen64]byte
		b.WriteByte('L')
		b.Write(tmp[:binary.PutUvarint(tmp[:], uint64(n))])
		b.Write(make([]byte, n))
	}

	t.Run("edg1/missing_then_many_R", func(t *testing.T) {
		frame := buildEDG1(t, func(b *bytes.Buffer) {
			for i := 0; i < 1000; i++ {
				var d digest
				binary.LittleEndian.PutUint64(d[:8], uint64(i+1))
				b.WriteByte('R')
				b.Write(d[:])
			}
			b.WriteByte('E')
		})
		_, _, err := decodeFrame(frame, want, newLRU(64<<20))
		if !errors.Is(err, errFrame) {
			t.Fatalf("expected errFrame for excess R after missing, got %v", err)
		}
	})

	t.Run("edg1/missing_then_overrun_L", func(t *testing.T) {
		frame := buildEDG1(t, func(b *bytes.Buffer) {
			var missing digest
			missing[0] = 0xAA
			b.WriteByte('R')
			b.Write(missing[:])
			writeLit(b, want+1) // single literal exceeds want even with chunksSeen=2 <= maxChunks
			b.WriteByte('E')
		})
		cache := newLRU(64 << 20)
		_, _, err := decodeFrame(frame, want, cache)
		if !errors.Is(err, errFrame) {
			t.Fatalf("expected errFrame for overrun L after missing, got %v", err)
		}
		if entries, _ := cache.stats(); entries != 0 {
			t.Fatalf("overrun literal polluted cache with %d entries", entries)
		}
	})

	t.Run("edg2/missing_then_many_R", func(t *testing.T) {
		frame := buildEDG2(t, func(b *bytes.Buffer) {
			for i := 0; i < 1000; i++ {
				var k digest16
				binary.LittleEndian.PutUint64(k[:8], uint64(i+1))
				b.WriteByte('R')
				b.Write(k[:])
			}
			b.WriteByte('E')
		})
		_, _, _, err := decodeFrame2(frame, want, newLRU(64<<20), newRecipeLRU(defaultRecipeBytes))
		if !errors.Is(err, errFrame) {
			t.Fatalf("expected errFrame for excess R after missing, got %v", err)
		}
	})

	t.Run("edg2/missing_then_overrun_L", func(t *testing.T) {
		frame := buildEDG2(t, func(b *bytes.Buffer) {
			var missing digest16
			missing[0] = 0xBB
			b.WriteByte('R')
			b.Write(missing[:])
			writeLit(b, want+1)
			b.WriteByte('E')
		})
		cache := newLRU(64 << 20)
		_, _, _, err := decodeFrame2(frame, want, cache, newRecipeLRU(defaultRecipeBytes))
		if !errors.Is(err, errFrame) {
			t.Fatalf("expected errFrame for overrun L after missing, got %v", err)
		}
		if entries, _ := cache.stats(); entries != 0 {
			t.Fatalf("overrun literal polluted cache with %d entries", entries)
		}
	})

	t.Run("edg2/missing_then_overrun_cached_R", func(t *testing.T) {
		cache := newLRU(64 << 20)
		big := make([]byte, want+1)
		bigKey := sha16(big)
		cache.put(bigKey, len(big), big)

		frame := buildEDG2(t, func(b *bytes.Buffer) {
			var missing digest16
			missing[0] = 0xCC
			b.WriteByte('R')
			b.Write(missing[:])
			b.WriteByte('R')
			b.Write(bigKey[:])
			b.WriteByte('E')
		})
		_, _, _, err := decodeFrame2(frame, want, cache, newRecipeLRU(defaultRecipeBytes))
		if !errors.Is(err, errFrame) {
			t.Fatalf("expected errFrame for cached R overrun after missing, got %v", err)
		}
	})

	t.Run("edg2/missing_then_overrun_D", func(t *testing.T) {
		frame := buildEDG2(t, func(b *bytes.Buffer) {
			var missing digest16
			missing[0] = 0xDD
			b.WriteByte('R')
			b.Write(missing[:])
			// chunksSeen becomes 1 + 4 = 5 > maxChunks (4).
			var tmp [binary.MaxVarintLen64]byte
			b.WriteByte('D')
			b.Write(tmp[:binary.PutUvarint(tmp[:], 4)])
			for i := 0; i < 4; i++ {
				var k digest16
				k[0] = byte(i + 1)
				b.Write(k[:])
			}
			b.WriteByte('E')
		})
		_, _, _, err := decodeFrame2(frame, want, newLRU(64<<20), newRecipeLRU(defaultRecipeBytes))
		if !errors.Is(err, errFrame) {
			t.Fatalf("expected errFrame for excess D chunks after missing, got %v", err)
		}
	})

	t.Run("want_zero_safe", func(t *testing.T) {
		f1 := buildEDG1(t, func(b *bytes.Buffer) { b.WriteByte('E') })
		if got, missing, err := decodeFrame(f1, 0, newLRU(64<<20)); err != nil || len(got) != 0 || len(missing) != 0 {
			t.Fatalf("edg1 want=0 empty: got=%d missing=%d err=%v", len(got), len(missing), err)
		}
		f2 := buildEDG2(t, func(b *bytes.Buffer) { b.WriteByte('E') })
		if got, mc, mr, err := decodeFrame2(f2, 0, newLRU(64<<20), newRecipeLRU(defaultRecipeBytes)); err != nil || len(got) != 0 || len(mc) != 0 || len(mr) != 0 {
			t.Fatalf("edg2 want=0 empty: got=%d mc=%d mr=%d err=%v", len(got), len(mc), len(mr), err)
		}
	})
}

func TestRecipeLRUEntryOverhead(t *testing.T) {
	r := newRecipeLRU(1024)
	h := []digest16{{1}}
	r.put(digest16{9}, h)
	entries, used := r.stats()
	wantUsed := int64(recipeEntryBytes + len(h)*len(digest16{}))
	if entries != 1 || used != wantUsed {
		t.Fatalf("recipeLRU stats = (%d, %d), want (1, %d)", entries, used, wantUsed)
	}
}
