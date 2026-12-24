package check

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Chaintable/pipeline/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/segmentio/kafka-go"
)

// This uses only public processing boundaries so the same test also runs on main.
// Healthy requests must not lose coverage simply because the batch takes >5s.
func TestPublishedRecheckCompletesHealthyLargeBatchLateFork(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			c, m := newRewriteChecker(t, 10)
			c.config.ForkScanLookback = 64
			if legacy {
				c.config.Version = ""
				c.config.OuterVersionNewBlockTopic = ""
			}
			blocks := make([]types.BlockContext, 160)
			for i := range blocks {
				blocks[i] = scanBlock(uint64(11 + i))
				m.set(t, c.blockValidationKey(&blocks[i]), false)
			}
			late := scanBlock(90)
			late.Hash = scanHash(0)
			lateKey := c.blockValidationKey(&late)
			var published atomic.Bool
			var reads atomic.Int32
			c.writeOuter = func(_ *kafka.Writer, n *types.OuterBlockChangeNotification) error {
				if n.BlockNumber == 170 {
					m.set(t, lateKey, false)
					published.Store(true)
				}
				return nil
			}
			options := c.outerS3Reader.Options()
			options.HTTPClient = scopeReadHTTPFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method == "GET" && r.URL.Query().Get("list-type") == "" {
					reads.Add(1)
				}
				if published.Load() {
					time.Sleep(50 * time.Millisecond)
				}
				return m.Do(r)
			})
			c.outerS3Reader = s3.New(options)
			c.lastWrittenBlockNumber = 170
			start := time.Now()
			if !c.processNotice(&types.BlockChangeNotification{NewBlocks: blocks}, nil, scanPosition(11)) {
				t.Fatal("large batch failed")
			}
			elapsed := time.Since(start)
			if elapsed < 5*time.Second || !m.isFork(t, lateKey) {
				t.Fatalf("lost late fork repair: elapsed=%v", elapsed)
			}
			for _, b := range blocks {
				if m.lists[c.blockValidationPrefix(b.BlockNumber)] < 2 {
					t.Fatalf("height %d not rechecked", b.BlockNumber)
				}
				if m.isFork(t, c.blockValidationKey(&b)) {
					t.Fatalf("canonical %d marked fork", b.BlockNumber)
				}
			}
			// One prefetch GET per canonical, plus canonical/fork reads for convergence
			// at the repaired height. A fresh GET at every post-publication height is extra.
			if got := reads.Load(); got != 163 {
				t.Fatalf("GETs=%d want 163", got)
			}
			t.Logf("RESULT repaired=true elapsed=%v GET=%d", elapsed, reads.Load())
			published.Store(false)
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { return nil }
			publishScanBlocks(t, c, m, []types.BlockContext{scanBlock(171), scanBlock(172)}, nil, 12)
			if c.latestOuterBlockChangeNotification.BlockNumber != 172 || !m.isFork(t, lateKey) {
				t.Fatal("next notice did not advance with repair preserved")
			}
		})
	}
}

func TestPublishedRecheckCanonicalReadFailureIsBestEffort(t *testing.T) {
	for _, initiallyFork := range []bool{false, true} {
		t.Run(fmt.Sprintf("initiallyFork=%v", initiallyFork), func(t *testing.T) {
			c, m := newRewriteChecker(t, 10)
			block := scanBlock(11)
			key := c.blockValidationKey(&block)
			m.set(t, key, initiallyFork)
			var published atomic.Bool
			var extra atomic.Int32
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { published.Store(true); return nil }
			options := c.outerS3Reader.Options()
			options.HTTPClient = scopeReadHTTPFunc(func(r *http.Request) (*http.Response, error) {
				if published.Load() && r.Method == "GET" && strings.TrimPrefix(r.URL.Path, "/bucket/") == key {
					extra.Add(1)
					return nil, errors.New("canonical reads after publication would stall")
				}
				return m.Do(r)
			})
			c.outerS3Reader = s3.New(options)
			c.lastWrittenBlockNumber = 11
			if !c.processNotice(&types.BlockChangeNotification{NewBlocks: []types.BlockContext{block}}, nil, scanPosition(11)) {
				t.Fatal("processing failed")
			}
			wantReads := int32(0)
			if initiallyFork {
				wantReads = 8
			}
			if extra.Load() != wantReads {
				t.Fatalf("canonical reads=%d want %d", extra.Load(), wantReads)
			}
			if m.isFork(t, key) {
				t.Fatal("canonical restoration lost")
			}
			m.mu.Lock()
			puts := m.puts
			m.mu.Unlock()
			want := 0
			if initiallyFork {
				want = 2
			}
			if puts != want {
				t.Fatalf("PUTs=%d want %d", puts, want)
			}
		})
	}
}

// Main already stops this best-effort recheck on an actual error. It must still
// return publication success, then process the following notice normally.
func TestPublishedRecheckFailureAllowsFollowingNotice(t *testing.T) {
	for _, fault := range []string{"LIST", "GET", "BODY", "PUT"} {
		t.Run(fault, func(t *testing.T) {
			c, m := newRewriteChecker(t, 10)
			block := scanBlock(11)
			m.set(t, c.blockValidationKey(&block), false)
			late := block
			late.Hash = scanHash(0)
			key := c.blockValidationKey(&late)
			var published atomic.Bool
			var injected atomic.Int32
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error {
				m.set(t, key, false)
				published.Store(true)
				return nil
			}
			options := c.outerS3Reader.Options()
			options.HTTPClient = scopeReadHTTPFunc(func(r *http.Request) (*http.Response, error) {
				list := r.URL.Query().Get("list-type") == "2"
				target := strings.TrimPrefix(r.URL.Path, "/bucket/") == key
				if published.Load() && ((fault == "LIST" && list) || (target && ((fault == "PUT" && r.Method == "PUT") || (fault != "PUT" && r.Method == "GET")))) {
					injected.Add(1)
					if fault == "BODY" {
						return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("invalid gzip body")), Request: r}, nil
					}
					return nil, errors.New("injected post-publication " + fault + " failure")
				}
				return m.Do(r)
			})
			c.outerS3Reader = s3.New(options)
			c.lastWrittenBlockNumber = 11
			if !c.processNotice(&types.BlockChangeNotification{NewBlocks: []types.BlockContext{block}}, nil, scanPosition(11)) {
				t.Fatal("auxiliary failure failed published notice")
			}
			if injected.Load() == 0 {
				t.Fatal("fault not exercised")
			}
			published.Store(false)
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { return nil }
			publishScanBlocks(t, c, m, []types.BlockContext{scanBlock(12)}, nil, 12)
			if c.latestOuterBlockChangeNotification.BlockNumber != 12 {
				t.Fatal("following notice blocked")
			}
			t.Logf("RESULT success=true next=12 fault=%s", fault)
		})
	}
}

func TestCanonicalHintPreservesInitialSnapshot(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("PUT-fails=%v", fail), func(t *testing.T) {
			c, m := newRewriteChecker(t, 10)
			block := scanBlock(11)
			key := c.blockValidationKey(&block)
			m.set(t, key, true)
			original := &types.BlockValidation{ValidationHash: 7, IsFork: true}
			hint := &blockPrefetch{validation: original, keys: []string{key}}
			if fail {
				m.before = func(r *http.Request) error {
					if r.Method == "PUT" {
						return errors.New("canonical PUT failed")
					}
					return nil
				}
			}
			_, err := c.rewriteForkBlocksAtHeight(block, hint)
			if (err != nil) != fail {
				t.Fatalf("err=%v fail=%v", err, fail)
			}
			if !original.IsFork {
				t.Fatal("mutated original snapshot before confirming PUT")
			}
			if !hint.validation.IsFork || hint.validation.ValidationHash != 7 {
				t.Fatal("initial canonical snapshot was changed")
			}
			if m.isFork(t, key) != fail {
				t.Fatal("unexpected S3 write result")
			}
		})
	}
}
