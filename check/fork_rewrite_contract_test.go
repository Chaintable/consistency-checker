package check

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Chaintable/consistency-checker/db"
	"github.com/Chaintable/pipeline/types"
	"github.com/segmentio/kafka-go"
)

func TestForkRewriteAttemptsCanonicalAfterThirdBranchFailure(t *testing.T) {
	for _, first := range []bool{false, true} {
		t.Run(fmt.Sprintf("canonicalFirst=%v", first), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, first, false)
			third := scanBlock(11)
			if first {
				third.Hash[0] = 0xff
			} else {
				third.Hash[31] = 1
			}
			key := c.blockValidationKey(&third)
			m.set(t, key, false)
			sent := 0
			m.before = func(r *http.Request) error {
				if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, key) {
					return errors.New("third branch PUT failed")
				}
				return nil
			}
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if c.processNotice(n, nil, scanPosition(13)) || sent != 0 {
				t.Fatal("strict third branch failure published")
			}
			if m.isFork(t, c.blockValidationKey(&n.NewBlocks[0])) {
				t.Fatal("third branch prevented canonical attempt")
			}
			m.before = nil
			if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
				t.Fatal("recovery failed")
			}
			assertOrderConverged(t, c, m, n)
			if !m.isFork(t, key) {
				t.Fatal("third branch not repaired")
			}
		})
	}
}

func TestForkRewriteRepairsLateThirdBranchBeforePublication(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, true, false)
	for _, b := range n.NewBlocks {
		m.set(t, c.blockValidationKey(&b), false)
	}
	third := scanBlock(11)
	third.Hash[0] = 0xff
	key := c.blockValidationKey(&third)
	m.set(t, key, true)
	old := c.blockValidationKey(&n.DropBlocks[0])
	released := false
	m.afterPut = func() {
		if !released && m.isFork(t, old) {
			released = true
			m.set(t, key, false)
		}
	}
	sent := 0
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error {
		if !m.isFork(t, key) {
			t.Fatal("published before repairing late third branch")
		}
		sent++
		return nil
	}
	if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 || !released {
		t.Fatal("late third branch scenario failed")
	}
}

func TestOrdinaryReorgOldMarksPrecedeDBCommit(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, true, false)
	for _, b := range n.NewBlocks {
		m.set(t, c.blockValidationKey(&b), false)
	}
	old := c.blockValidationKey(&n.DropBlocks[0])
	reads, sent := 0, 0
	m.before = func(r *http.Request) error {
		if r.Method == "GET" && strings.HasSuffix(r.URL.Path, old) {
			reads++
			if reads == 2 {
				panic("stop after DB commit")
			}
		}
		return nil
	}
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
	func() {
		defer func() {
			if recover() != "stop after DB commit" {
				t.Fatal("missing stop")
			}
		}()
		c.processNotice(n, nil, scanPosition(13))
	}()
	if sent != 0 {
		t.Fatal("published before stop")
	}
	hash, ok, err := db.DB.GetCanonicalHashByNum(11)
	if err != nil || !ok || hash != n.NewBlocks[0].Hash {
		t.Fatal("stop did not follow canonical commit")
	}
	assertOrderConverged(t, c, m, n)
	m.before = nil
	c = restartOrderChecker(t, c)
	c.lastWrittenBlockNumber = 13
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
	if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
		t.Fatal("restart did not recover")
	}
}

func TestForkRewriteShutdownStopsRequestsAndPublication(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, true, false)
	canonical := c.blockValidationKey(&n.NewBlocks[0])
	stopped, extra, sent := false, 0, 0
	m.before = func(r *http.Request) error {
		if stopped {
			extra++
			return errors.New("request after shutdown")
		}
		if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, canonical) {
			stopped = true
			close(c.quit)
			return errors.New("canonical PUT failed during shutdown")
		}
		return nil
	}
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
	if c.processNotice(n, nil, scanPosition(13)) || !stopped || extra != 0 || sent != 0 {
		t.Fatalf("shutdown: stopped=%v requests=%d events=%d", stopped, extra, sent)
	}
}

func TestInjectedRetryWaitPreservesAttemptsAndCancellation(t *testing.T) {
	c := &Checker{quit: make(chan struct{})}
	waits := []time.Duration{}
	c.waitRetry = func(ctx context.Context, d time.Duration) error { waits = append(waits, d); return ctx.Err() }
	sentinel := errors.New("S3 failure")
	calls := 0
	err := c.retryWithBackoff(context.Background(), "test", s3RetryMaxWait, func() error { calls++; return sentinel })
	if !errors.Is(err, sentinel) || calls != 8 || len(waits) != 7 {
		t.Fatalf("calls=%d waits=%d err=%v", calls, len(waits), err)
	}
	close(c.quit)
	err = c.retryWithBackoff(context.Background(), "stopped", s3RetryMaxWait, func() error { calls++; return nil })
	if !errors.Is(err, context.Canceled) || calls != 8 {
		t.Fatal("shutdown started another attempt")
	}
}

func TestStrictListedDropFailureResumesAfterRestart(t *testing.T) {
	for _, fork := range []bool{false, true} {
		for _, fault := range []string{"GET", "PUT"} {
			t.Run(fmt.Sprintf("canonicalFork=%v/%s", fork, fault), func(t *testing.T) {
				c, m, n := prepareHeightRewrite(t, true, false)
				for _, b := range n.NewBlocks {
					m.set(t, c.blockValidationKey(&b), fork)
				}
				old := c.blockValidationKey(&n.DropBlocks[0])
				sent := 0
				writer := func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
				m.before = func(r *http.Request) error {
					if r.Method == fault && strings.HasSuffix(r.URL.Path, old) {
						return errors.New("listed old unavailable")
					}
					return nil
				}
				c.writeOuter = writer
				if c.processNotice(n, nil, scanPosition(13)) || sent != 0 {
					t.Fatal("listed old failure published")
				}
				if fault == "PUT" && m.isFork(t, c.blockValidationKey(&n.NewBlocks[0])) {
					t.Fatal("old PUT failure prevented canonical attempt")
				}
				c = restartOrderChecker(t, c)
				c.lastWrittenBlockNumber = 13
				c.writeOuter = writer
				if c.processNotice(n, nil, scanPosition(13)) || sent != 0 {
					t.Fatal("restart ignored persistent old failure")
				}
				m.before = nil
				if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
					t.Fatal("fault recovery failed")
				}
				assertOrderConverged(t, c, m, n)
				if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
					t.Fatal("completed replay duplicated events")
				}
			})
		}
	}
}
