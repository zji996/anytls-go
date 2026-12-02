package main

import (
	"bufio"
	"bytes"
	"compress/flate"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
)

// EDG1 frame: "EDG1" + deflate stream of records, then 'E'.
//
//	'L' uvarint(len) bytes   literal chunk; the decoder caches it
//	'R' 32-byte sha256       chunk the decoder already holds
//
// EDG2 frame: "EDG2" + 1-byte compression flag (0=raw, 1=zstd) + record stream, then 'E'.
//
//	'L' uvarint(len) bytes           literal chunk; decoder caches sha256(bytes)[:16]
//	'R' 16-byte digest16             single cached chunk reference
//	'D' uvarint(k) <k*16B digest16>  define recipe (1<=k<=maxRecipeChunks) and expand
//	'M' 16-byte rid                  macro reference to a previously defined recipe
const (
	frameMagic  = "EDG1"
	frameMagic2 = "EDG2"

	edg2CompRaw  byte = 0
	edg2CompZstd byte = 1

	minRecipeChunks = 8
	maxRecipeChunks = 128
	recipeCutMask   = 0x1F // 1/32 cut probability -> avg ~32 chunks (~300 KiB)

	frontEDG2Window   = 512 << 10
	defaultEDG2Window = 1 << 20
	encodeEDG2Window  = 2 << 20
	maxEDG2Window     = 4 << 20
)

type encodeResult struct {
	frame          []byte
	refBytes       int
	litBytes       int
	refs           int
	literals       int
	recipesDefined int
	recipesUsed    int
	// litHashes are the chunks this frame claimed in the index; the caller
	// settles them once the decoder has answered or cannot have read them.
	litHashes []digest16
	// recipeHashes are the recipes ('D') this frame claimed in encoder.recipes;
	// settled with litHashes so in-flight frames never emit 'M' prematurely.
	recipeHashes []digest16
}

// compression is how much CPU a frame's new content gets. References to
// cached chunks cost the same in every mode.
type compression int

const (
	compressAuto    compression = iota // EDG1: BestSpeed (+HuffmanOnly fallback); EDG2: zstd (SpeedFastest on front, SpeedDefault on encode)
	compressHuffman                    // EDG1: HuffmanOnly; EDG2: zstd SpeedFastest
	compressOff                        // EDG1: stored deflate; EDG2: raw uncompressed
)

func parseCompression(s string) (compression, error) {
	switch s {
	case "auto":
		return compressAuto, nil
	case "huffman":
		return compressHuffman, nil
	case "off":
		return compressOff, nil
	}
	return 0, fmt.Errorf("unknown compression %q, want auto, huffman or off", s)
}

// edg2Options configures zstd compression for EDG2 encoding. Zero values use
// safe defaults (1 MiB window, SpeedDefault for compressAuto).
type edg2Options struct {
	zstdWindow int
	zstdLevel  zstd.EncoderLevel
}

func validEDG2Window(w int) bool {
	return w >= zstd.MinWindowSize && w <= maxEDG2Window && w&(w-1) == 0
}

// ---- hot-path pools (flate, bufio, zstd) ---------------------------------

var (
	bufioWriterPool = sync.Pool{
		New: func() any { return bufio.NewWriterSize(nil, 64<<10) },
	}
	bufioReaderPool = sync.Pool{
		New: func() any { return bufio.NewReaderSize(nil, 64<<10) },
	}
	flateBestSpeedPool   sync.Pool
	flateHuffmanOnlyPool sync.Pool
	flateNoCompPool      sync.Pool
	flateReaderPool      sync.Pool
)

func getBufioWriter(w io.Writer) *bufio.Writer {
	bw := bufioWriterPool.Get().(*bufio.Writer)
	bw.Reset(w)
	return bw
}

func putBufioWriter(bw *bufio.Writer) {
	bw.Reset(nil)
	bufioWriterPool.Put(bw)
}

func getBufioReader(r io.Reader) *bufio.Reader {
	br := bufioReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	return br
}

func putBufioReader(br *bufio.Reader) {
	br.Reset(nil)
	bufioReaderPool.Put(br)
}

func flateWriterPoolFor(level int) *sync.Pool {
	switch level {
	case flate.BestSpeed:
		return &flateBestSpeedPool
	case flate.HuffmanOnly:
		return &flateHuffmanOnlyPool
	case flate.NoCompression:
		return &flateNoCompPool
	default:
		return nil
	}
}

func getFlateWriter(dst io.Writer, level int) (*flate.Writer, error) {
	if pool := flateWriterPoolFor(level); pool != nil {
		if v := pool.Get(); v != nil {
			zw := v.(*flate.Writer)
			zw.Reset(dst)
			return zw, nil
		}
	}
	return flate.NewWriter(dst, level)
}

func putFlateWriter(level int, zw *flate.Writer) {
	zw.Reset(nil)
	if pool := flateWriterPoolFor(level); pool != nil {
		pool.Put(zw)
	}
}

// emptyFlateReader is a stateless io.Reader + io.ByteReader so resetting a
// pooled flate.Reader before Put releases the previous reader with zero allocs.
type emptyFlateReader struct{}

func (emptyFlateReader) Read([]byte) (int, error) { return 0, io.EOF }
func (emptyFlateReader) ReadByte() (byte, error)  { return 0, io.EOF }

func getFlateReader(src io.Reader) io.ReadCloser {
	if v := flateReaderPool.Get(); v != nil {
		fr := v.(io.ReadCloser)
		fr.(flate.Resetter).Reset(src, nil)
		return fr
	}
	return flate.NewReader(src)
}

func putFlateReader(fr io.ReadCloser) {
	fr.(flate.Resetter).Reset(emptyFlateReader{}, nil)
	flateReaderPool.Put(fr)
}

// zstdEncPool is a strictly bounded channel pool of single-threaded *zstd.Encoder
// instances, preventing unbounded window-memory growth on small routers.
type zstdEncKey struct {
	level  zstd.EncoderLevel
	window int
}

type zstdEncPool struct {
	ch      chan *zstd.Encoder
	created atomic.Int32
	cap     int32
	level   zstd.EncoderLevel
	window  int
}

var zstdEncPools sync.Map // zstdEncKey -> *zstdEncPool

func frameZstdPoolCap() int {
	return max(2, min(4, runtime.GOMAXPROCS(0)))
}

func getZstdEncPool(level zstd.EncoderLevel, window int) *zstdEncPool {
	key := zstdEncKey{level: level, window: window}
	if v, ok := zstdEncPools.Load(key); ok {
		return v.(*zstdEncPool)
	}
	n := frameZstdPoolCap()
	p := &zstdEncPool{
		ch:     make(chan *zstd.Encoder, n),
		cap:    int32(n),
		level:  level,
		window: window,
	}
	actual, _ := zstdEncPools.LoadOrStore(key, p)
	return actual.(*zstdEncPool)
}

func (p *zstdEncPool) get() (*zstd.Encoder, error) {
	select {
	case enc := <-p.ch:
		return enc, nil
	default:
	}
	for {
		n := p.created.Load()
		if n >= p.cap {
			return <-p.ch, nil
		}
		if p.created.CompareAndSwap(n, n+1) {
			enc, err := zstd.NewWriter(nil,
				zstd.WithEncoderLevel(p.level),
				zstd.WithWindowSize(p.window),
				zstd.WithEncoderConcurrency(1),
				zstd.WithLowerEncoderMem(true),
				zstd.WithEncoderCRC(false),
				zstd.WithAllLitEntropyCompression(true),
			)
			if err != nil {
				p.created.Add(-1)
				return nil, err
			}
			return enc, nil
		}
	}
}

func (p *zstdEncPool) put(enc *zstd.Encoder) {
	enc.Reset(nil)
	p.ch <- enc
}

// zstdDecPool is a bounded channel pool of single-threaded streaming *zstd.Decoder
// instances for EDG2 decoding.
type zstdDecPool struct {
	ch      chan *zstd.Decoder
	created atomic.Int32
	cap     int32
}

var frameZstdDecPool = sync.OnceValue(func() *zstdDecPool {
	n := frameZstdPoolCap()
	return &zstdDecPool{
		ch:  make(chan *zstd.Decoder, n),
		cap: int32(n),
	}
})

func (p *zstdDecPool) get() (*zstd.Decoder, error) {
	select {
	case dec := <-p.ch:
		return dec, nil
	default:
	}
	for {
		n := p.created.Load()
		if n >= p.cap {
			return <-p.ch, nil
		}
		if p.created.CompareAndSwap(n, n+1) {
			dec, err := zstd.NewReader(nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderLowmem(true),
				zstd.WithDecoderMaxWindow(maxEDG2Window),
			)
			if err != nil {
				p.created.Add(-1)
				return nil, err
			}
			return dec, nil
		}
	}
}

func (p *zstdDecPool) put(dec *zstd.Decoder) {
	dec.Reset(nil)
	p.ch <- dec
}

// ---- EDG1 ----------------------------------------------------------------

// encodeFrame replaces chunks the peer is believed to hold with 32-byte EDG1
// references. Records are streamed into the deflater from body, so besides body
// only the frame is held: 2x the body at most, which the encoder's budget counts on.
func encodeFrame(body []byte, known *lru, mode compression) (encodeResult, error) {
	var res encodeResult
	pieces := chunks(body)
	n := len(pieces)
	sums := make([]digest, n)
	keys := make([]digest16, n)
	sizes := make([]int, n)
	states := make([]uint8, n)
	for i, piece := range pieces {
		sum := sha256.Sum256(piece)
		sums[i] = sum
		keys[i] = digestKey(sum)
		sizes[i] = len(piece)
	}
	res.litHashes = known.claimBatch(keys, sizes, states)
	size := 1 // the closing 'E'
	for i, piece := range pieces {
		if states[i] != chunkLiteral {
			size += 1 + len(digest{})
			res.refs++
			res.refBytes += len(piece)
			continue
		}
		size += 1 + uvarintLen(uint64(len(piece))) + len(piece)
		res.literals++
		res.litBytes += len(piece)
	}
	writeRecords := func(w io.Writer) error {
		bw := getBufioWriter(w)
		defer putBufioWriter(bw)
		var tmp [binary.MaxVarintLen64]byte
		for i, piece := range pieces {
			if states[i] != chunkLiteral {
				bw.WriteByte('R')
				bw.Write(sums[i][:])
				continue
			}
			bw.WriteByte('L')
			bw.Write(tmp[:binary.PutUvarint(tmp[:], uint64(len(piece)))])
			bw.Write(piece)
		}
		bw.WriteByte('E')
		return bw.Flush()
	}
	level := flate.BestSpeed
	switch mode {
	case compressHuffman:
		level = flate.HuffmanOnly
	case compressOff:
		level = flate.NoCompression
	}
	// Sized once: like readBody, growing multi-MiB buffers stalls small routers.
	// Stored blocks are deflate's worst case.
	buf := bytes.NewBuffer(make([]byte, 0, len(frameMagic)+size+size/64+64))
	if err := deflate(buf, writeRecords, level); err != nil {
		return res, err
	}
	// Since Go 1.27 BestSpeed stores what it cannot match, such as base64
	// images, which Huffman coding alone still shrinks by a quarter. The
	// records are rebuilt from body, so the same buffer takes the second try.
	if mode == compressAuto && buf.Len()*10 > size*9 {
		buf.Reset()
		if err := deflate(buf, writeRecords, flate.HuffmanOnly); err != nil {
			return res, err
		}
	}
	res.frame = buf.Bytes()
	return res, nil
}

func uvarintLen(x uint64) int {
	var tmp [binary.MaxVarintLen64]byte
	return binary.PutUvarint(tmp[:], x)
}

func deflate(buf *bytes.Buffer, writeRecords func(io.Writer) error, level int) error {
	buf.WriteString(frameMagic)
	zw, err := getFlateWriter(buf, level)
	if err != nil {
		return err
	}
	defer putFlateWriter(level, zw)
	if err := writeRecords(zw); err != nil {
		return err
	}
	return zw.Close()
}

var errFrame = errors.New("malformed dedup frame")

// decodeFrame rebuilds an EDG1 body. Literals are cached even when some
// references are missing, so missing 32-byte hashes can be returned on 409.
func decodeFrame(frame []byte, want int, cache *lru) (body []byte, missing []digest, err error) {
	if want < 0 || !bytes.HasPrefix(frame, []byte(frameMagic)) {
		return nil, nil, errFrame
	}
	maxChunks := want/minChunk + 2
	maxStream := int64(want) + int64(maxChunks)*int64(1+binary.MaxVarintLen64+len(digest{})) + 64
	fr := getFlateReader(bytes.NewReader(frame[len(frameMagic):]))
	defer putFlateReader(fr)
	r := getBufioReader(io.LimitReader(fr, maxStream))
	defer putBufioReader(r)

	out := make([]byte, 0, want)
	var knownBytes, chunksSeen int
	for {
		tag, err := r.ReadByte()
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %v", errFrame, err)
		}
		switch tag {
		case 'E':
			if len(missing) == 0 && len(out) != want {
				return nil, nil, fmt.Errorf("%w: length %d, want %d", errFrame, len(out), want)
			}
			return out, missing, nil
		case 'L':
			chunksSeen++
			if chunksSeen > maxChunks {
				return nil, nil, fmt.Errorf("%w: too many chunks", errFrame)
			}
			n, err := binary.ReadUvarint(r)
			if err != nil || n == 0 || n > maxChunk {
				return nil, nil, fmt.Errorf("%w: literal length", errFrame)
			}
			knownBytes += int(n)
			if knownBytes > want {
				return nil, nil, fmt.Errorf("%w: overrun", errFrame)
			}
			piece := make([]byte, n)
			if _, err := io.ReadFull(r, piece); err != nil {
				return nil, nil, fmt.Errorf("%w: literal body", errFrame)
			}
			cache.put(sha16(piece), len(piece), piece)
			if len(missing) == 0 {
				out = append(out, piece...)
			}
		case 'R':
			chunksSeen++
			if chunksSeen > maxChunks {
				return nil, nil, fmt.Errorf("%w: too many chunks", errFrame)
			}
			var sum digest
			if _, err := io.ReadFull(r, sum[:]); err != nil {
				return nil, nil, fmt.Errorf("%w: reference", errFrame)
			}
			piece, ok := cache.get(digestKey(sum))
			if !ok {
				missing = append(missing, sum)
				continue
			}
			knownBytes += len(piece)
			if knownBytes > want {
				return nil, nil, fmt.Errorf("%w: overrun", errFrame)
			}
			if len(missing) == 0 {
				out = append(out, piece...)
			}
		default:
			return nil, nil, fmt.Errorf("%w: tag %q", errFrame, tag)
		}
	}
}

// ---- EDG2 ----------------------------------------------------------------

// recipeID computes sha256("R1" || h_0 || ... || h_{k-1})[:16] without heap
// allocation for any valid recipe length (1 <= len(hashes) <= maxRecipeChunks).
func recipeID(hashes []digest16) digest16 {
	var buf [2 + maxRecipeChunks*16]byte
	buf[0], buf[1] = 'R', '1'
	off := 2
	for i := range hashes {
		copy(buf[off:], hashes[i][:])
		off += len(digest16{})
	}
	return digestKey(sha256.Sum256(buf[:off]))
}

type edg2Rec struct {
	tag   byte // 'L', 'R', 'D', 'M'
	start int  // piece index for 'L', 'R', 'D'
	count int  // chunk count for 'D'
	rid   digest16
}

type pendingRecipe struct {
	slot  int
	start int
	count int
}

// encodeFrame2 builds an EDG2 frame with 16-byte chunk references, two-level
// recipes ('D'/'M') over contiguous confirmed-held chunk runs, and streaming
// zstd compression (with AllLitEntropyCompression enabled).
func encodeFrame2(body []byte, known, recipes *lru, mode compression, opts edg2Options) (encodeResult, error) {
	var res encodeResult
	pieces := chunks(body)
	n := len(pieces)
	keys := make([]digest16, n)
	sizes := make([]int, n)
	states := make([]uint8, n)
	for i, piece := range pieces {
		keys[i] = sha16(piece)
		sizes[i] = len(piece)
	}
	res.litHashes = known.claimBatch(keys, sizes, states)

	// Plan records from body pieces without copying any payload bytes.
	recs := make([]edg2Rec, 0, n/4+16)
	var candMeta []pendingRecipe
	var candKeys []digest16
	var candSizes []int

	size := 1 // closing 'E'
	i := 0
	for i < n {
		switch states[i] {
		case chunkLiteral:
			recs = append(recs, edg2Rec{tag: 'L', start: i})
			size += 1 + uvarintLen(uint64(len(pieces[i]))) + len(pieces[i])
			res.literals++
			res.litBytes += len(pieces[i])
			i++
		case chunkInFrame:
			// Repeat of a literal earlier in this frame: emit 'R' only, never a recipe.
			recs = append(recs, edg2Rec{tag: 'R', start: i})
			size += 1 + len(digest16{})
			res.refs++
			res.refBytes += len(pieces[i])
			i++
		case chunkHeld:
			runStart := i
			for i < n && states[i] == chunkHeld {
				res.refs++
				res.refBytes += len(pieces[i])
				i++
			}
			runEnd := i
			if recipes == nil {
				for j := runStart; j < runEnd; j++ {
					recs = append(recs, edg2Rec{tag: 'R', start: j})
					size += 1 + len(digest16{})
				}
				continue
			}
			// Content-defined recipe boundaries over the contiguous held run.
			segStart := runStart
			for j := runStart; j < runEnd; j++ {
				segLen := j - segStart + 1
				if segLen >= minRecipeChunks && (segLen == maxRecipeChunks || binary.LittleEndian.Uint16(keys[j][:2])&recipeCutMask == 0) {
					slot := len(recs)
					recs = append(recs, edg2Rec{})
					candMeta = append(candMeta, pendingRecipe{slot: slot, start: segStart, count: segLen})
					candKeys = append(candKeys, recipeID(keys[segStart:j+1]))
					candSizes = append(candSizes, recipeEntryBytes+segLen*len(digest16{}))
					segStart = j + 1
				}
			}
			tailLen := runEnd - segStart
			if tailLen >= minRecipeChunks {
				slot := len(recs)
				recs = append(recs, edg2Rec{})
				candMeta = append(candMeta, pendingRecipe{slot: slot, start: segStart, count: tailLen})
				candKeys = append(candKeys, recipeID(keys[segStart:runEnd]))
				candSizes = append(candSizes, recipeEntryBytes+tailLen*len(digest16{}))
			} else {
				for j := segStart; j < runEnd; j++ {
					recs = append(recs, edg2Rec{tag: 'R', start: j})
					size += 1 + len(digest16{})
				}
			}
		}
	}

	if len(candKeys) > 0 {
		rStates := make([]uint8, len(candKeys))
		res.recipeHashes = recipes.claimBatch(candKeys, candSizes, rStates)
		for j, meta := range candMeta {
			if rStates[j] == chunkLiteral {
				recs[meta.slot] = edg2Rec{tag: 'D', start: meta.start, count: meta.count}
				size += 1 + uvarintLen(uint64(meta.count)) + meta.count*len(digest16{})
				res.recipesDefined++
			} else {
				recs[meta.slot] = edg2Rec{tag: 'M', rid: candKeys[j]}
				size += 1 + len(digest16{})
				res.recipesUsed++
			}
		}
	}

	writeRecords := func(bw *bufio.Writer) error {
		var tmp [binary.MaxVarintLen64]byte
		for _, rec := range recs {
			switch rec.tag {
			case 'L':
				piece := pieces[rec.start]
				bw.WriteByte('L')
				bw.Write(tmp[:binary.PutUvarint(tmp[:], uint64(len(piece)))])
				bw.Write(piece)
			case 'R':
				bw.WriteByte('R')
				bw.Write(keys[rec.start][:])
			case 'D':
				bw.WriteByte('D')
				bw.Write(tmp[:binary.PutUvarint(tmp[:], uint64(rec.count))])
				for k := 0; k < rec.count; k++ {
					bw.Write(keys[rec.start+k][:])
				}
			case 'M':
				bw.WriteByte('M')
				bw.Write(rec.rid[:])
			}
		}
		bw.WriteByte('E')
		return bw.Flush()
	}

	if mode == compressOff {
		buf := bytes.NewBuffer(make([]byte, 0, len(frameMagic2)+1+size))
		buf.WriteString(frameMagic2)
		buf.WriteByte(edg2CompRaw)
		bw := getBufioWriter(buf)
		err := writeRecords(bw)
		putBufioWriter(bw)
		if err != nil {
			return res, err
		}
		res.frame = buf.Bytes()
		return res, nil
	}

	level := opts.zstdLevel
	if mode == compressHuffman {
		level = zstd.SpeedFastest
	} else if level == 0 {
		level = zstd.SpeedDefault
	}
	window := opts.zstdWindow
	if !validEDG2Window(window) {
		window = defaultEDG2Window
	}

	pool := getZstdEncPool(level, window)
	enc, err := pool.get()
	if err != nil {
		return res, err
	}
	defer pool.put(enc)

	buf := bytes.NewBuffer(make([]byte, 0, len(frameMagic2)+1+size+size/64+64))
	buf.WriteString(frameMagic2)
	buf.WriteByte(edg2CompZstd)
	enc.Reset(buf)

	bw := getBufioWriter(enc)
	werr := writeRecords(bw)
	putBufioWriter(bw)
	cerr := enc.Close()
	if werr != nil {
		return res, werr
	}
	if cerr != nil {
		return res, cerr
	}
	res.frame = buf.Bytes()
	return res, nil
}

// decodeFrame2 rebuilds an EDG2 body. Literals and defined recipes are cached
// even when some references are missing, and every hit on 'M' refreshes the
// underlying chunk LRU. If any chunk inside 'M' is missing, both the missing
// chunk(s) and the recipe ID are reported and the recipe is evicted so one 409
// converges cleanly.
func decodeFrame2(frame []byte, want int, cache *lru, recipes *recipeLRU) (body []byte, missingChunks []digest16, missingRecipes []digest16, err error) {
	if want < 0 || len(frame) < len(frameMagic2)+1 || string(frame[:len(frameMagic2)]) != frameMagic2 {
		return nil, nil, nil, errFrame
	}
	maxChunks := want/minChunk + 2
	maxStream := int64(want) + int64(maxChunks)*int64(1+binary.MaxVarintLen64+len(digest{})) + 64
	payload := frame[len(frameMagic2)+1:]
	var src io.Reader
	switch frame[len(frameMagic2)] {
	case edg2CompRaw:
		src = bytes.NewReader(payload)
	case edg2CompZstd:
		pool := frameZstdDecPool()
		dec, err := pool.get()
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %v", errFrame, err)
		}
		defer pool.put(dec)
		if err := dec.Reset(bytes.NewReader(payload)); err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %v", errFrame, err)
		}
		src = dec
	default:
		return nil, nil, nil, fmt.Errorf("%w: compression %d", errFrame, frame[len(frameMagic2)])
	}

	r := getBufioReader(io.LimitReader(src, maxStream))
	defer putBufioReader(r)

	var seenMissingChunks map[digest16]struct{}
	var seenMissingRecipes map[digest16]struct{}
	addMissingChunk := func(h digest16) {
		if seenMissingChunks == nil {
			seenMissingChunks = make(map[digest16]struct{})
		}
		if _, dup := seenMissingChunks[h]; !dup {
			seenMissingChunks[h] = struct{}{}
			missingChunks = append(missingChunks, h)
		}
	}
	addMissingRecipe := func(rid digest16) {
		if seenMissingRecipes == nil {
			seenMissingRecipes = make(map[digest16]struct{})
		}
		if _, dup := seenMissingRecipes[rid]; !dup {
			seenMissingRecipes[rid] = struct{}{}
			missingRecipes = append(missingRecipes, rid)
		}
	}

	out := make([]byte, 0, want)
	var knownBytes, chunksSeen int
	var rawHashes [maxRecipeChunks * 16]byte
	for {
		tag, err := r.ReadByte()
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %v", errFrame, err)
		}
		switch tag {
		case 'E':
			if len(missingChunks) == 0 && len(missingRecipes) == 0 && len(out) != want {
				return nil, nil, nil, fmt.Errorf("%w: length %d, want %d", errFrame, len(out), want)
			}
			return out, missingChunks, missingRecipes, nil
		case 'L':
			chunksSeen++
			if chunksSeen > maxChunks {
				return nil, nil, nil, fmt.Errorf("%w: too many chunks", errFrame)
			}
			n, err := binary.ReadUvarint(r)
			if err != nil || n == 0 || n > maxChunk {
				return nil, nil, nil, fmt.Errorf("%w: literal length", errFrame)
			}
			knownBytes += int(n)
			if knownBytes > want {
				return nil, nil, nil, fmt.Errorf("%w: overrun", errFrame)
			}
			piece := make([]byte, n)
			if _, err := io.ReadFull(r, piece); err != nil {
				return nil, nil, nil, fmt.Errorf("%w: literal body", errFrame)
			}
			cache.put(sha16(piece), len(piece), piece)
			if len(missingChunks) == 0 && len(missingRecipes) == 0 {
				out = append(out, piece...)
			}
		case 'R':
			chunksSeen++
			if chunksSeen > maxChunks {
				return nil, nil, nil, fmt.Errorf("%w: too many chunks", errFrame)
			}
			var key digest16
			if _, err := io.ReadFull(r, key[:]); err != nil {
				return nil, nil, nil, fmt.Errorf("%w: reference", errFrame)
			}
			piece, ok := cache.get(key)
			if !ok {
				addMissingChunk(key)
				continue
			}
			knownBytes += len(piece)
			if knownBytes > want {
				return nil, nil, nil, fmt.Errorf("%w: overrun", errFrame)
			}
			if len(missingChunks) == 0 && len(missingRecipes) == 0 {
				out = append(out, piece...)
			}
		case 'D':
			k, err := binary.ReadUvarint(r)
			if err != nil || k == 0 || k > maxRecipeChunks {
				return nil, nil, nil, fmt.Errorf("%w: recipe count", errFrame)
			}
			chunksSeen += int(k)
			if chunksSeen > maxChunks {
				return nil, nil, nil, fmt.Errorf("%w: too many chunks", errFrame)
			}
			need := int(k) * len(digest16{})
			if _, err := io.ReadFull(r, rawHashes[:need]); err != nil {
				return nil, nil, nil, fmt.Errorf("%w: recipe body", errFrame)
			}
			hashes := make([]digest16, k)
			for i := 0; i < int(k); i++ {
				copy(hashes[i][:], rawHashes[i*len(digest16{}):])
			}
			rid := recipeID(hashes)
			if recipes != nil {
				recipes.put(rid, hashes)
			}
			for _, h := range hashes {
				piece, ok := cache.get(h)
				if !ok {
					addMissingChunk(h)
					continue
				}
				knownBytes += len(piece)
				if knownBytes > want {
					return nil, nil, nil, fmt.Errorf("%w: overrun", errFrame)
				}
				if len(missingChunks) == 0 && len(missingRecipes) == 0 {
					out = append(out, piece...)
				}
			}
		case 'M':
			var rid digest16
			if _, err := io.ReadFull(r, rid[:]); err != nil {
				return nil, nil, nil, fmt.Errorf("%w: recipe reference", errFrame)
			}
			var hashes []digest16
			var ok bool
			if recipes != nil {
				hashes, ok = recipes.get(rid)
			}
			if !ok {
				chunksSeen++
				if chunksSeen > maxChunks {
					return nil, nil, nil, fmt.Errorf("%w: too many chunks", errFrame)
				}
				addMissingRecipe(rid)
				continue
			}
			chunksSeen += len(hashes)
			if chunksSeen > maxChunks {
				return nil, nil, nil, fmt.Errorf("%w: too many chunks", errFrame)
			}
			chunkMissing := false
			for _, h := range hashes {
				piece, hit := cache.get(h)
				if !hit {
					chunkMissing = true
					addMissingChunk(h)
					continue
				}
				knownBytes += len(piece)
				if knownBytes > want {
					return nil, nil, nil, fmt.Errorf("%w: overrun", errFrame)
				}
				if len(missingChunks) == 0 && len(missingRecipes) == 0 {
					out = append(out, piece...)
				}
			}
			if chunkMissing {
				addMissingRecipe(rid)
				recipes.remove(rid)
			}
		default:
			return nil, nil, nil, fmt.Errorf("%w: tag %q", errFrame, tag)
		}
	}
}
