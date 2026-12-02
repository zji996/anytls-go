//go:build dedupimages && nodynamic

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	stdimage "image"
	"image/color"
	"image/draw"
	stdpng "image/png"
	"sync"
	"testing"
	"time"

	"github.com/gen2brain/webp"
)

// screenshot draws flat panels with text-like strokes and a gradient, which
// PNG keeps losslessly and WebP shrinks.
func screenshot(w, h int) []byte {
	img := stdimage.NewRGBA(stdimage.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			c := color.RGBA{uint8(x * 255 / w), uint8(y * 255 / h), uint8((x ^ y) & 0xff), 255}
			if y%20 < 12 && (x*7+y*3)%13 < 5 {
				c = color.RGBA{20, 20, 30, 255}
			}
			img.Set(x, y, c)
		}
	}
	var b bytes.Buffer
	stdpng.Encode(&b, img)
	return b.Bytes()
}

func TestWebpTranscoderIsDeterministicAndSmaller(t *testing.T) {
	transcode, err := webpTranscoder(90)
	if err != nil {
		t.Fatal(err)
	}
	in := base64.StdEncoding.AppendEncode(nil, screenshot(640, 400))
	a, err := transcode(in)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := transcode(bytes.Clone(in))
	if !bytes.Equal(a, b) {
		t.Fatal("the same PNG gave two different WebPs")
	}
	if len(a) >= len(in) {
		t.Fatalf("WebP %d bytes is not smaller than PNG %d", len(a), len(in))
	}
	raw, err := base64.StdEncoding.DecodeString(string(a))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := webp.DecodeConfig(bytes.NewReader(raw))
	if err != nil || cfg.Width != 640 || cfg.Height != 400 {
		t.Fatalf("output is not a 640x400 WebP: %+v %v", cfg, err)
	}
}

func TestWebpTranscoderAgreesWithItselfAcrossWorkers(t *testing.T) {
	transcode, _ := webpTranscoder(85)
	in := base64.StdEncoding.AppendEncode(nil, screenshot(800, 500))
	want, err := transcode(in)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	outs := make([][]byte, 4)
	for i := range outs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			outs[i], _ = transcode(in)
		}()
	}
	wg.Wait()
	for i, out := range outs {
		if !bytes.Equal(out, want) {
			t.Fatalf("worker %d encoded the same PNG to other bytes", i)
		}
	}
}

func TestWebpTranscoderRejectsWhatItMustNotTouch(t *testing.T) {
	transcode, _ := webpTranscoder(90)
	png := screenshot(64, 64)
	// An acTL chunk before IDAT marks an animated PNG.
	animated := bytes.Replace(png, []byte("IDAT"), []byte("acTLIDAT"), 1)
	cases := map[string][]byte{
		"not base64": []byte("@@@@"),
		"not a PNG":  base64.StdEncoding.AppendEncode(nil, []byte("GIF89a not a png at all")),
		"animated":   base64.StdEncoding.AppendEncode(nil, animated),
	}
	for name, in := range cases {
		if _, err := transcode(in); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestWebpStageSendsARealWebp(t *testing.T) {
	transcode, _ := webpTranscoder(85)
	s := newImageStage(imageConfig{mode: imagesWebp, quality: 85, workers: 2, wait: 10 * time.Second,
		queueBytes: 64 << 20, cacheBytes: 64 << 20}, transcode)
	png := "data:image/png;base64," + base64.StdEncoding.EncodeToString(screenshot(800, 500))
	body := []byte(`{"input":[{"type":"input_image","image_url":"` + png + `"}]}`)
	got := s.process(context.Background(), body)
	imgs := findDataImages(got)
	if len(imgs) != 1 || imgs[0].mime != "webp" {
		t.Fatalf("want one WebP data URL, got %+v (stats %v)", imgs, s.snapshot())
	}
	raw, err := base64.StdEncoding.DecodeString(string(got[imgs[0].start:imgs[0].end]))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := webp.DecodeConfig(bytes.NewReader(raw))
	if err != nil || cfg.Width != 800 || cfg.Height != 500 {
		t.Fatalf("not an 800x500 WebP: %+v %v", cfg, err)
	}
	if !bytes.HasPrefix(got, []byte(`{"input":[{"type":"input_image","image_url":"data:image/webp;base64,`)) ||
		!bytes.HasSuffix(got, []byte(`"}]}`)) {
		t.Fatal("the JSON around the image changed")
	}
}

func TestImagePix16BitMatchesDraw(t *testing.T) {
	// Cover alpha=0, opaque (0xffff), and semi-transparent alphas crossed with
	// boundary high/low 8-bit channel values, including out-of-range premultiplied
	// channels for RGBA64.
	alphas := []uint16{
		0x0000, 0x0001, 0x0002, 0x007f, 0x0080, 0x00ff,
		0x0100, 0x0101, 0x1234, 0x7fff, 0x8000, 0x8001,
		0xfeff, 0xff00, 0xfffe, 0xffff,
	}
	channels := []uint16{
		0x0000, 0x0001, 0x007f, 0x0080, 0x00ff,
		0x0100, 0x0101, 0x01ff, 0x1234, 0x7fff,
		0x8000, 0xabcd, 0xfeff, 0xff00, 0xfffe, 0xffff,
	}
	w, h := len(channels), len(alphas)

	nrgba64 := stdimage.NewNRGBA64(stdimage.Rect(0, 0, w, h))
	rgba64 := stdimage.NewRGBA64(stdimage.Rect(0, 0, w, h))
	for y, a := range alphas {
		for x, c := range channels {
			g := channels[(x+5)%len(channels)]
			b := channels[(x+11)%len(channels)]
			nrgba64.SetNRGBA64(x, y, color.NRGBA64{R: c, G: g, B: b, A: a})
			// Mix valid premultiplied values (scaled by a) and raw boundary values.
			if x%2 == 0 {
				rgba64.SetRGBA64(x, y, color.RGBA64{
					R: uint16(uint32(c) * uint32(a) / 0xffff),
					G: uint16(uint32(g) * uint32(a) / 0xffff),
					B: uint16(uint32(b) * uint32(a) / 0xffff),
					A: a,
				})
			} else {
				rgba64.SetRGBA64(x, y, color.RGBA64{R: c, G: g, B: b, A: a})
			}
		}
	}

	check := func(name string, img stdimage.Image) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			b := img.Bounds()
			ref := stdimage.NewNRGBA(stdimage.Rect(0, 0, b.Dx(), b.Dy()))
			draw.Draw(ref, ref.Bounds(), img, b.Min, draw.Src)

			gotPix, gotW, gotH, gotStride := imagePix(img)
			if gotW != b.Dx() || gotH != b.Dy() || gotStride != 4*b.Dx() {
				t.Fatalf("geometry (%d,%d,%d), want (%d,%d,%d)", gotW, gotH, gotStride, b.Dx(), b.Dy(), 4*b.Dx())
			}
			if !bytes.Equal(gotPix, ref.Pix) {
				for i := 0; i < len(gotPix) && i < len(ref.Pix); i += 4 {
					if !bytes.Equal(gotPix[i:i+4], ref.Pix[i:i+4]) {
						px := i / 4
						t.Fatalf("first mismatch at (%d,%d): got %v, want %v",
							px%b.Dx(), px/b.Dx(), gotPix[i:i+4], ref.Pix[i:i+4])
					}
				}
				t.Fatalf("length mismatch: got %d, want %d", len(gotPix), len(ref.Pix))
			}
		})
	}

	check("NRGBA64", nrgba64)
	check("RGBA64", rgba64)
	check("NRGBA64_subimage", nrgba64.SubImage(stdimage.Rect(3, 2, w-2, h-1)))
	check("RGBA64_subimage", rgba64.SubImage(stdimage.Rect(3, 2, w-2, h-1)))
	check("NRGBA64_empty", stdimage.NewNRGBA64(stdimage.Rect(0, 0, 0, 0)))
	check("RGBA64_empty", stdimage.NewRGBA64(stdimage.Rect(0, 0, 0, 0)))

	// End-to-end 16-bit PNG transcode parity against gen2brain/webp reference.
	transcode, err := webpTranscoder(85)
	if err != nil {
		t.Fatal(err)
	}
	opts := webp.Options{Quality: 85, Method: webpMethod}
	for _, tc := range []struct {
		name string
		img  stdimage.Image
	}{
		{"png_nrgba64", nrgba64},
		{"png_rgba64_opaque", func() stdimage.Image {
			m := stdimage.NewRGBA64(stdimage.Rect(0, 0, 64, 48))
			for y := 0; y < 48; y++ {
				for x := 0; x < 64; x++ {
					m.SetRGBA64(x, y, color.RGBA64{
						R: uint16(x * 1024), G: uint16(y * 1365), B: uint16((x ^ y) * 1024), A: 0xffff,
					})
				}
			}
			return m
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pngBuf bytes.Buffer
			if err := stdpng.Encode(&pngBuf, tc.img); err != nil {
				t.Fatal(err)
			}
			inB64 := base64.StdEncoding.AppendEncode(nil, pngBuf.Bytes())
			gotB64, err := transcode(inB64)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := stdpng.Decode(bytes.NewReader(pngBuf.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			var refBuf bytes.Buffer
			if err := webp.Encode(&refBuf, decoded, opts); err != nil {
				t.Fatal(err)
			}
			wantB64 := base64.StdEncoding.AppendEncode(nil, refBuf.Bytes())
			if !bytes.Equal(gotB64, wantB64) {
				t.Fatalf("16-bit PNG transcode diverged from reference encoder (got %d bytes, want %d)", len(gotB64), len(wantB64))
			}
		})
	}
}
