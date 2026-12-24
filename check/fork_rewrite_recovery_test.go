package check

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/Chaintable/consistency-checker/db"
	"github.com/Chaintable/pipeline/types"
	"github.com/segmentio/kafka-go"
)

func prepareOrderBoundary(t *testing.T, legacy bool) (*Checker, *memoryScanS3, *types.BlockChangeNotification) {
	t.Helper()
	c, m := newRewriteChecker(t, 10)
	if legacy {
		c.config.Version = ""
		c.config.OuterVersionNewBlockTopic = ""
		c.config.ForkScanLookback = 64
	}
	old := []types.BlockContext{scanBlock(11), scanBlock(12), scanBlock(13)}
	publishScanBlocks(t, c, m, old, nil, 11)
	news := replayReplacementBlocks()[:1]
	m.set(t, c.blockValidationKey(&news[0]), true)
	c.lastWrittenBlockNumber = 11
	return c, m, &types.BlockChangeNotification{DropBlocks: old, NewBlocks: news}
}

func assertOrderConverged(t *testing.T, c *Checker, m *memoryScanS3, n *types.BlockChangeNotification) {
	t.Helper()
	for _, b := range n.DropBlocks {
		if !m.isFork(t, c.blockValidationKey(&b)) {
			t.Fatalf("old %d not repaired", b.BlockNumber)
		}
	}
	for _, b := range n.NewBlocks {
		if m.isFork(t, c.blockValidationKey(&b)) {
			t.Fatalf("new %d still fork", b.BlockNumber)
		}
	}
}

func restartOrderChecker(t *testing.T, c *Checker) *Checker {
	t.Helper()
	tail := *c.latestOuterBlockChangeNotification
	next := &Checker{config: c.config, waitRetry: c.waitRetry, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: &tail, lastWrittenBlockNumber: 11, checkReplicas: func(h uint64) (*ReplicaStateChangeNotification, error) { return readyState(h), nil }, writeOuter: func(*kafka.Writer, *types.OuterBlockChangeNotification) error { return nil }}
	reopenForkScan(t, next)
	return next
}

func TestForkRewriteFirstTailWriteKeepsPreviousDB(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			c, m, n := prepareOrderBoundary(t, legacy)
			crash := errors.New("stop before first S3 PUT")
			m.before = func(r *http.Request) error {
				if r.Method == "PUT" {
					panic(crash)
				}
				return nil
			}
			sent := 0
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			func() {
				defer func() {
					if got := recover(); got != crash {
						t.Fatalf("crash=%v", got)
					}
				}()
				c.processNotice(n, nil, scanPosition(12))
			}()
			if sent != 0 {
				t.Fatal("published before S3 work")
			}
			m.before = nil
			c = restartOrderChecker(t, c)
			oldInfo, err := db.DB.GetBlockInfoByHash(n.DropBlocks[0].Hash)
			if err != nil {
				t.Fatal(err)
			}
			newInfo, newErr := db.DB.GetBlockInfoByHash(n.NewBlocks[0].Hash)
			newCanonical := newErr == nil && !newInfo.IsFork
			_, tailMapped, err := db.DB.GetCanonicalHashByNum(13)
			if err != nil {
				t.Fatal(err)
			}
			if oldInfo.IsFork || newErr == nil || newCanonical || !tailMapped {
				t.Fatal("DB became visible before the first old-tail write")
			}
			t.Logf("SNAPSHOT after_reopen old11_rpc_fork=%v new11_rpc_canonical=%v old13_mapping=%v old11_s3_fork=%v new11_s3_fork=%v outer_height=%d", oldInfo.IsFork, newCanonical, tailMapped, m.isFork(t, c.blockValidationKey(&n.DropBlocks[0])), m.isFork(t, c.blockValidationKey(&n.NewBlocks[0])), c.latestOuterBlockChangeNotification.BlockNumber)
			if !legacy && c.forkState.Pending != nil {
				if _, err := c.scanContinuousBatch(context.Background(), 13, c.forkState.Generation); !errors.Is(err, errScanNoCanonical) {
					t.Fatalf("pending scan=%v", err)
				}
			}
			if !c.processNotice(n, nil, scanPosition(12)) {
				t.Fatal("restart replay failed")
			}
			assertOrderConverged(t, c, m, n)
			t.Log("RECOVERED crash-before-first-PUT=true")
		})
	}
}

func TestForkRewriteOverlapFailurePreservesTailBeforeRestart(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			c, m, n := prepareOrderBoundary(t, legacy)
			canonicalKey := c.blockValidationKey(&n.NewBlocks[0])
			m.before = func(r *http.Request) error {
				if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, canonicalKey) {
					return errors.New("canonical write unavailable")
				}
				return nil
			}
			sent := 0
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if c.processNotice(n, nil, scanPosition(12)) || sent != 0 {
				t.Fatal("overlap fault should block before publication")
			}
			for _, b := range n.DropBlocks[1:] {
				if !m.isFork(t, c.blockValidationKey(&b)) {
					t.Fatal("strict overlap failure skipped old-tail repair")
				}
			}
			t.Logf("SNAPSHOT blocked old12_fork=%v old13_fork=%v", m.isFork(t, c.blockValidationKey(&n.DropBlocks[1])), m.isFork(t, c.blockValidationKey(&n.DropBlocks[2])))
			m.before = nil
			c = restartOrderChecker(t, c)
			if !c.processNotice(n, nil, scanPosition(12)) {
				t.Fatal("failed to recover after restart")
			}
			assertOrderConverged(t, c, m, n)
			t.Log("RECOVERED overlap-failure=true")
		})
	}
}

func TestForkRewriteTailFaultTimingMatchesMain(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, onset := range []string{"before-tail", "overlap-GET", "canonical-PUT"} {
			for _, method := range []string{"GET", "PUT"} {
				t.Run(fmt.Sprintf("legacy=%v/%s/%s", legacy, onset, method), func(t *testing.T) {
					c, m, n := prepareOrderBoundary(t, legacy)
					canonicalKey := c.blockValidationKey(&n.NewBlocks[0])
					overlapKey := c.blockValidationKey(&n.DropBlocks[0])
					tailKey := c.blockValidationKey(&n.DropBlocks[2])
					// Initial prefetch reads only the replacement, so these flags are touched
					// serially after prefetch has joined.
					outage := onset == "before-tail"
					injected := 0
					tailWrites := 0
					m.before = func(r *http.Request) error {
						if (onset == "canonical-PUT" && r.Method == "PUT" && strings.HasSuffix(r.URL.Path, canonicalKey)) || (onset == "overlap-GET" && r.Method == "GET" && strings.HasSuffix(r.URL.Path, overlapKey)) {
							outage = true
						}
						if r.Method == method && strings.HasSuffix(r.URL.Path, tailKey) && outage {
							injected++
							return errors.New("old tail unavailable")
						}
						if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, tailKey) {
							tailWrites++
						}
						return nil
					}
					sent := 0
					c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
					if !c.processNotice(n, nil, scanPosition(12)) || sent != 4 {
						t.Fatalf("best-effort failure blocked publication: events=%d", sent)
					}
					if !outage {
						t.Fatal("fault onset was not reached")
					}
					wantRepaired := onset != "before-tail"
					if m.isFork(t, tailKey) != wantRepaired {
						t.Fatal("tail repair differs from main's ordering")
					}
					if wantRepaired && (tailWrites != 1 || injected != 0) {
						t.Fatal("tail was postponed into the later fault window")
					}
					if !wantRepaired && injected == 0 {
						t.Fatal("early fault was not exercised")
					}
					if !m.isFork(t, c.blockValidationKey(&n.DropBlocks[1])) || m.isFork(t, canonicalKey) {
						t.Fatal("tail fault interrupted other repairs")
					}
					m.before = nil
					c = restartOrderChecker(t, c)
					if !c.processNotice(n, nil, scanPosition(12)) {
						t.Fatal("completed replay failed")
					}
					if c.config.ContinuousForkScan() {
						scanThrough(t, c, 11)
					}
					c.config.ForkScanLookback = 64
					c.scanRecentForkBlocks(context.Background())
					publishScanBlocks(t, c, m, replayReplacementBlocks()[1:], nil, 13)
					if m.isFork(t, tailKey) != wantRepaired {
						t.Fatal("unexpected tail state after completed replay and next notice")
					}
					t.Logf("RESULT repaired=%v expected=%v next=12", m.isFork(t, tailKey), wantRepaired)
				})
			}
		}
	}
}

func TestForkRewriteKafkaFailureReplaysCommittedIndex(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			c, m, n := prepareOrderBoundary(t, legacy)
			calls, sent := 0, 0
			outerTail := *c.latestOuterBlockChangeNotification
			c.writeOuter = func(_ *kafka.Writer, event *types.OuterBlockChangeNotification) error {
				hash, ok, err := db.DB.GetCanonicalHashByNum(11)
				if err != nil || !ok || hash != n.NewBlocks[0].Hash {
					t.Fatal("publication preceded canonical index commit")
				}
				assertOrderConverged(t, c, m, n)
				calls++
				if calls == 2 {
					return errors.New("Kafka unavailable")
				}
				sent++
				outerTail = *event
				return nil
			}
			if c.processNotice(n, nil, scanPosition(12)) || sent != 1 {
				t.Fatal("Kafka failure not exercised")
			}
			puts := m.puts
			// Startup reads the actual Kafka tail, including successful drops.
			c.latestOuterBlockChangeNotification = &outerTail
			c = restartOrderChecker(t, c)
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if !c.processNotice(n, nil, scanPosition(12)) || sent != 4 {
				t.Fatal("partial publication did not resume")
			}
			if m.puts != puts {
				t.Fatal("Kafka retry needlessly rewrote S3")
			}
		})
	}
}

func TestForkRewritePrefetchFailureDoesNotRereadCanonical(t *testing.T) {
	c, m, n := prepareOrderBoundary(t, false)
	key := c.blockValidationKey(&n.NewBlocks[0])
	oldKey := c.blockValidationKey(&n.DropBlocks[0])
	reads, atDrop := 0, 0
	m.before = func(r *http.Request) error {
		if r.Method == "GET" && strings.HasSuffix(r.URL.Path, key) {
			reads++
			return errors.New("validation unavailable")
		}
		if r.Method == "GET" && strings.HasSuffix(r.URL.Path, oldKey) {
			atDrop = reads
		}
		return nil
	}
	sent := 0
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
	if c.processNotice(n, nil, scanPosition(12)) || sent != 0 {
		t.Fatal("invalid validation published")
	}
	if atDrop == 0 || reads != atDrop {
		t.Fatal("extra canonical reads after known prefetch failure")
	}
	for _, b := range n.DropBlocks[1:] {
		if !m.isFork(t, c.blockValidationKey(&b)) {
			t.Fatal("prefetch failure skipped old tails")
		}
	}
	m.before = nil
	if !c.processNotice(n, nil, scanPosition(12)) || sent != 4 {
		t.Fatal("prefetch retry failed")
	}
}

func TestForkRewriteLatePUTFailureRetriesAfterRestart(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, legacy)
			trigger := c.blockValidationKey(&n.NewBlocks[0])
			target := c.blockValidationKey(&n.DropBlocks[1])
			outage := false
			m.before = func(r *http.Request) error {
				if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, trigger) {
					outage = true
				}
				if outage && r.Method == "PUT" && strings.HasSuffix(r.URL.Path, target) {
					return errors.New("late old-block PUT outage")
				}
				return nil
			}
			sent := 0
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if c.processNotice(n, nil, scanPosition(13)) || sent != 0 {
				t.Fatal("listed old failure published")
			}
			if m.isFork(t, target) {
				t.Fatal("old-block fault not exercised")
			}
			for i, block := range n.NewBlocks {
				hash, ok, err := db.DB.GetCanonicalHashByNum(block.BlockNumber)
				if err != nil || !ok || hash != block.Hash || m.isFork(t, c.blockValidationKey(&block)) != (i > 1) {
					t.Fatal("unexpected partial canonical state")
				}
			}
			m.before = nil
			c = restartOrderChecker(t, c)
			c.lastWrittenBlockNumber = 13
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
				t.Fatal("restart replay did not recover")
			}
			assertOrderConverged(t, c, m, n)
			next := scanBlock(14)
			next.ParentHash = n.NewBlocks[2].Hash
			publishScanBlocks(t, c, m, []types.BlockContext{next}, nil, 14)
			if !c.processNotice(&types.BlockChangeNotification{NewBlocks: []types.BlockContext{next}}, nil, scanPosition(14)) || sent != 7 {
				t.Fatal("following notice or replay failed")
			}
		})
	}
}

func TestForkRewriteShortChainRestartsAtEveryBoundary(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, phase := range []string{"before-PUT", "after-PUT", "overlap-GET"} {
			for stop := 1; stop <= 4; stop++ {
				if phase == "overlap-GET" && stop != 1 {
					continue
				}
				t.Run(fmt.Sprintf("legacy=%v/%s/%d", legacy, phase, stop), func(t *testing.T) {
					c, m, n := prepareOrderBoundary(t, legacy)
					overlapKey := c.blockValidationKey(&n.DropBlocks[0])
					crash := errors.New("interrupted notice")
					writes, sent := 0, 0
					m.before = func(r *http.Request) error {
						if phase == "overlap-GET" && r.Method == "GET" && strings.HasSuffix(r.URL.Path, overlapKey) {
							panic(crash)
						}
						if phase == "before-PUT" && r.Method == "PUT" {
							writes++
							if writes == stop {
								panic(crash)
							}
						}
						return nil
					}
					m.afterPut = func() {
						if phase == "after-PUT" {
							writes++
							if writes == stop {
								panic(crash)
							}
						}
					}
					c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
					func() {
						defer func() {
							if got := recover(); got != crash {
								t.Fatalf("crash=%v", got)
							}
						}()
						c.processNotice(n, nil, scanPosition(12))
					}()
					if sent != 0 {
						t.Fatal("published before completing S3 rewrites")
					}
					// Old tails precede the batch; switch-back overlap writes follow it.
					committed := phase != "overlap-GET" && stop >= 3
					old, err := db.DB.GetBlockInfoByHash(n.DropBlocks[0].Hash)
					if err != nil || old.IsFork != committed {
						t.Fatal("unexpected canonical batch boundary", err)
					}
					_, newErr := db.DB.GetBlockInfoByHash(n.NewBlocks[0].Hash)
					if (newErr == nil) != committed {
						t.Fatal("unexpected new index visibility")
					}
					if c.config.ContinuousForkScan() && (c.forkState.Pending != nil) != committed {
						t.Fatal("pending differs from main's commit boundary")
					}
					m.before = nil
					m.afterPut = nil
					c = restartOrderChecker(t, c)
					if c.config.ContinuousForkScan() && committed {
						if _, err := c.scanContinuousBatch(context.Background(), 13, c.forkState.Generation); !errors.Is(err, errScanNoCanonical) {
							t.Fatal("pending publication was scanned", err)
						}
					} else if !c.config.ContinuousForkScan() {
						c.scanRecentForkBlocks(context.Background())
					}
					c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
					if !c.processNotice(n, nil, scanPosition(12)) {
						t.Fatal("interrupted notice did not replay")
					}
					assertOrderConverged(t, c, m, n)
					if sent != 4 {
						t.Fatalf("events=%d want4", sent)
					}
					if !c.processNotice(n, nil, scanPosition(12)) || sent != 4 {
						t.Fatal("completed replay duplicated publication")
					}
					if c.config.ContinuousForkScan() && c.forkState.Pending != nil {
						t.Fatal("completed notice left pending state")
					}
					publishScanBlocks(t, c, m, replayReplacementBlocks()[1:], nil, 13)
					if c.latestOuterBlockChangeNotification.BlockNumber != 12 {
						t.Fatal("following notice did not advance")
					}
					t.Log("RECOVERED complete=true flags=true next=12")
				})
			}
		}
	}
}

func TestForkRewriteListFailureStillAttemptsKnownDrop(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, fault := range []string{"", "GET", "PUT"} {
			t.Run(fmt.Sprintf("legacy=%v/oldFault=%s", legacy, fault), func(t *testing.T) {
				c, m, n := prepareOrderBoundary(t, legacy)
				key := c.blockValidationKey(&n.DropBlocks[0])
				gets, puts := 0, 0
				m.before = func(r *http.Request) error {
					if strings.HasSuffix(r.URL.Path, key) {
						if r.Method == "GET" {
							gets++
						}
						if r.Method == "PUT" {
							puts++
						}
						if r.Method == fault {
							return errors.New("known old object unavailable")
						}
					}
					if r.URL.Query().Get("list-type") == "2" && r.URL.Query().Get("prefix") == c.blockValidationPrefix(11) {
						return errors.New("height LIST unavailable")
					}
					return nil
				}
				sent := 0
				c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
				before := dropRewriteFailures(t)
				if c.processNotice(n, nil, scanPosition(12)) || sent != 0 {
					t.Fatal("LIST fault did not block the original strict height check")
				}
				if gets == 0 || (fault != "GET" && puts == 0) {
					t.Fatal("LIST prevented the independent known-drop attempt")
				}
				if m.isFork(t, key) != (fault == "") {
					t.Fatal("unexpected old-object repair result")
				}
				hash, ok, err := db.DB.GetCanonicalHashByNum(11)
				if err != nil || !ok || hash != n.NewBlocks[0].Hash {
					t.Fatal("LIST failure moved main's canonical commit boundary", err)
				}
				if c.config.ContinuousForkScan() && c.forkState.Pending == nil {
					t.Fatal("unpublished canonical batch lost Pending")
				}
				wantFailures := float64(0)
				if fault != "" {
					wantFailures = 1
				}
				if delta := dropRewriteFailures(t) - before; delta != wantFailures {
					t.Fatalf("drop failures=%v want=%v", delta, wantFailures)
				}
				m.before = nil
				c = restartOrderChecker(t, c)
				c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
				if !c.processNotice(n, nil, scanPosition(12)) || sent != 4 {
					t.Fatal("LIST recovery did not replay")
				}
				assertOrderConverged(t, c, m, n)
			})
		}
	}
}

func TestForkRewriteTransientListFailureDoesNotGateCanonical(t *testing.T) {
	for _, fault := range []string{"GET", "PUT"} {
		t.Run(fault, func(t *testing.T) {
			c, m, n := prepareOrderBoundary(t, false)
			oldKey := c.blockValidationKey(&n.DropBlocks[0])
			canonicalKey := c.blockValidationKey(&n.NewBlocks[0])
			lists, attempts, sent := 0, 0, 0
			m.before = func(r *http.Request) error {
				if r.URL.Query().Get("list-type") == "2" && r.URL.Query().Get("prefix") == c.blockValidationPrefix(11) {
					lists++
					if lists <= 8 {
						return errors.New("prefetch LIST unavailable")
					}
				}
				if r.Method == fault && strings.HasSuffix(r.URL.Path, oldKey) {
					attempts++
					if attempts <= 8 {
						if lists != 8 {
							t.Fatal("old attempt waited for another LIST")
						}
						return errors.New("initial old attempt failed")
					}

				}
				if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, canonicalKey) && sent == 0 && attempts != 9 {
					t.Fatal("canonical did not follow the independent old attempt")
				}
				return nil
			}
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if !c.processNotice(n, nil, scanPosition(12)) || sent != 4 {
				t.Fatal("best-effort fallback blocked canonical or publication")
			}
			assertOrderConverged(t, c, m, n)
			wantAttempts := 9
			if fault == "GET" {
				wantAttempts = 12
			} // Foreground and post-publication convergence both reread the repaired object.
			if attempts != wantAttempts {
				t.Fatalf("post-publication recheck attempts=%d want=%d", attempts, wantAttempts)
			}
		})
	}
}

// A pre-commit crash may let the original scan undo an old-tail mark. Preserve
// main's best-effort availability even if that tail is unreadable on replay.
func TestForkRewritePreCommitTailFailureMatchesMain(t *testing.T) {
	for _, continuous := range []bool{false, true} {
		t.Run(fmt.Sprintf("continuous=%v", continuous), func(t *testing.T) {
			c, m := newRewriteChecker(t, 10)
			if !continuous {
				c.config.ForkScanLookback = 64
			}
			old := []types.BlockContext{scanBlock(11), scanBlock(12), scanBlock(13)}
			publishScanBlocks(t, c, m, old, nil, 11)
			news := replayReplacementBlocks()[:1]
			m.set(t, c.blockValidationKey(&news[0]), true)
			c.lastWrittenBlockNumber = 11
			tailKey := c.blockValidationKey(&old[2])
			crash := errors.New("stop after first tail PUT")
			m.afterPut = func() { panic(crash) }
			func() {
				defer func() {
					if got := recover(); got != crash {
						t.Fatalf("crash=%v", got)
					}
				}()
				c.processNotice(&types.BlockChangeNotification{DropBlocks: old, NewBlocks: news}, nil, scanPosition(12))
			}()
			m.afterPut = nil
			c = &Checker{config: c.config, waitRetry: c.waitRetry, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: c.latestOuterBlockChangeNotification, lastWrittenBlockNumber: 11, checkReplicas: c.checkReplicas}
			reopenForkScan(t, c)
			if continuous {
				scanThrough(t, c, 13)
			} else {
				c.scanRecentForkBlocks(context.Background())
			}
			if m.isFork(t, tailKey) {
				t.Fatal("original scan did not restore the pre-commit canonical tail")
			}
			m.before = func(r *http.Request) error {
				if r.Method == "GET" && strings.HasSuffix(r.URL.Path, tailKey) {
					return errors.New("old tail unavailable after restart")
				}
				return nil
			}
			sent := 0
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if !c.processNotice(&types.BlockChangeNotification{DropBlocks: old, NewBlocks: news}, nil, scanPosition(12)) || sent != 4 {
				t.Fatal("unreadable old tail blocked replacement")
			}
			if m.isFork(t, tailKey) || m.isFork(t, c.blockValidationKey(&news[0])) {
				t.Fatal("unexpected flags at main's best-effort boundary")
			}
			publishScanBlocks(t, c, m, replayReplacementBlocks()[1:], nil, 13)
			if sent != 5 {
				t.Fatal("old tail blocked following input")
			}
			t.Log("pre-commit scan and unreadable tail match main: replacement and following input published")
		})
	}
}
