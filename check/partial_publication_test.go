package check

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Chaintable/consistency-checker/db"
	"github.com/Chaintable/consistency-checker/metrics"
	"github.com/Chaintable/pipeline/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/ethereum/go-ethereum/common"
	dto "github.com/prometheus/client_model/go"
	"github.com/segmentio/kafka-go"
)

func replayReplacementBlocks() []types.BlockContext {
	return []types.BlockContext{
		{BlockNumber: 11, Hash: common.HexToHash("0xab11"), ParentHash: scanHash(10)},
		{BlockNumber: 12, Hash: common.HexToHash("0xab12"), ParentHash: common.HexToHash("0xab11")},
	}
}

func TestReplaySwitchBackRestoresCanonical(t *testing.T) {
	c, m := newRewriteChecker(t, 10)
	a := []types.BlockContext{scanBlock(11), scanBlock(12)}
	publishScanBlocks(t, c, m, a, nil, 11)
	b := replayReplacementBlocks()
	for _, block := range b {
		m.set(t, c.blockValidationKey(&block), false)
	}
	if !c.processNotice(&types.BlockChangeNotification{DropBlocks: a, NewBlocks: b}, nil, scanPosition(12)) {
		t.Fatal("forward reorg failed")
	}
	for _, block := range a {
		if !m.isFork(t, c.blockValidationKey(&block)) {
			t.Fatal("old A was not fork")
		}
	}
	// Do not recreate A validations: their actual S3 values are still true.
	if !c.processNotice(&types.BlockChangeNotification{DropBlocks: b, NewBlocks: a}, nil, scanPosition(13)) {
		t.Fatal("switch-back failed")
	}
	for _, block := range a {
		if m.isFork(t, c.blockValidationKey(&block)) {
			t.Fatal("A canonical remained true")
		}
	}
	for _, block := range b {
		if !m.isFork(t, c.blockValidationKey(&block)) {
			t.Fatal("B was not fork")
		}
	}
}

// Resume from every publication boundary, with or without restarting, in both
// output modes. The authoritative Kafka tail is persisted independently of RAM.
func TestPartialPublicationResumesEveryBoundary(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, reorg := range []bool{false, true} {
			for _, restart := range []bool{false, true} {
				count := 2
				if reorg {
					count = 4
				}
				for failAt := 0; failAt < count; failAt++ {
					name := fmt.Sprintf("legacy=%v/reorg=%v/restart=%v/fail=%d", legacy, reorg, restart, failAt)
					t.Run(name, func(t *testing.T) {
						c, m := newRewriteChecker(t, 10)
						if legacy {
							c.config.Version = ""
							c.config.OuterVersionNewBlockTopic = ""
							c.config.ForkScanLookback = 64
						}
						var drops []types.BlockContext
						if reorg {
							drops = []types.BlockContext{scanBlock(11), scanBlock(12)}
							publishScanBlocks(t, c, m, drops, nil, 11)
						}
						blocks := replayReplacementBlocks()
						for _, b := range blocks {
							m.set(t, c.blockValidationKey(&b), false)
						}
						c.lastWrittenBlockNumber = 12
						var sent []outerNoticeKey
						outerTail := *c.latestOuterBlockChangeNotification
						c.writeOuter = func(_ *kafka.Writer, n *types.OuterBlockChangeNotification) error {
							if len(sent) == failAt {
								return errors.New("injected publication failure")
							}
							sent = append(sent, outerNoticeKey{hash: n.Hash, isFork: n.IsFork})
							outerTail = *n
							return nil
						}
						n := &types.BlockChangeNotification{DropBlocks: drops, NewBlocks: blocks}
						if c.processNotice(n, nil, scanPosition(12)) {
							t.Fatal("expected failure")
						}
						if restart {
							// Fresh Checker and reopened Pebble: no currentNotice/delivered survives.
							c = &Checker{config: c.config, waitRetry: c.waitRetry, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: &outerTail, lastWrittenBlockNumber: 12, checkReplicas: func(h uint64) (*ReplicaStateChangeNotification, error) { return readyState(h), nil }}
							reopenForkScan(t, c)
						}
						c.writeOuter = func(_ *kafka.Writer, n *types.OuterBlockChangeNotification) error {
							sent = append(sent, outerNoticeKey{hash: n.Hash, isFork: n.IsFork})
							return nil
						}
						if !c.processNotice(n, nil, scanPosition(12)) {
							t.Fatal("replay did not resume")
						}
						if !c.processNotice(n, nil, scanPosition(12)) {
							t.Fatal("completed replay failed")
						}
						var want []outerNoticeKey
						for i := len(drops) - 1; i >= 0; i-- {
							want = append(want, outerNoticeKey{hash: drops[i].Hash, isFork: true})
						}
						for _, b := range blocks {
							want = append(want, outerNoticeKey{hash: b.Hash})
						}
						if !slices.Equal(sent, want) {
							t.Fatalf("published sequence = %v, want %v", sent, want)
						}
						for _, b := range blocks {
							if m.isFork(t, c.blockValidationKey(&b)) {
								t.Fatal("replacement remains fork")
							}
						}
						for _, b := range drops {
							if !m.isFork(t, c.blockValidationKey(&b)) {
								t.Fatal("dropped block remains canonical")
							}
						}
						if c.latestOuterBlockChangeNotification.Hash != blocks[1].Hash {
							t.Fatal("wrong completed head")
						}
						if !legacy && (c.forkState.Pending != nil || c.forkState.Position.Offset != 12) {
							t.Fatal("pending publication not completed")
						}
					})
				}
			}
		}
	}
}

func TestPartialReplayRejectsInvalidEvidence(t *testing.T) {
	for _, kind := range []string{"parent", "height", "ancestor", "canonical", "chain", "duplicate"} {
		t.Run(kind, func(t *testing.T) {
			c, m := newRewriteChecker(t, 10)
			drops := []types.BlockContext{scanBlock(11), scanBlock(12)}
			publishScanBlocks(t, c, m, drops, nil, 11)
			blocks := replayReplacementBlocks()
			if err := db.DB.WriteBlockInfos(blocks, []int64{1, 2}); err != nil {
				t.Fatal(err)
			}
			c.latestOuterBlockChangeNotification = &types.OuterBlockChangeNotification{ChainID: 56, Hash: blocks[0].Hash, BlockNumber: 11}
			switch kind {
			case "parent":
				blocks[1].ParentHash = common.Hash{}
			case "height":
				blocks[1].BlockNumber = 14
			case "ancestor":
				drops[0].ParentHash = common.HexToHash("0xdead")
			case "canonical":
				if err := db.DB.WriteBlockInfos(drops, []int64{1, 2}); err != nil {
					t.Fatal(err)
				}
			case "chain":
				c.latestOuterBlockChangeNotification.ChainID = 999
			case "duplicate":
				drops[0].Hash = blocks[0].Hash
			}
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error {
				t.Fatal("invalid replay published a message")
				return nil
			}
			if c.processNotice(&types.BlockChangeNotification{DropBlocks: drops, NewBlocks: blocks}, nil, scanPosition(12)) {
				t.Fatal("accepted invalid replay")
			}
		})
	}
}

func TestPartialPublicationKeepsDestinationsIndependent(t *testing.T) {
	for _, failVersion := range []bool{true, false} {
		t.Run(fmt.Sprintf("failVersion=%v", failVersion), func(t *testing.T) {
			c, m := newRewriteChecker(t, 10)
			old := []types.BlockContext{scanBlock(11), scanBlock(12)}
			publishScanBlocks(t, c, m, old, nil, 11)
			blocks := replayReplacementBlocks()
			for _, b := range blocks {
				m.set(t, c.blockValidationKey(&b), false)
			}
			c.outerVersionNewBlockWriter = &kafka.Writer{}
			c.outerSingletonNewBlockWriter = &kafka.Writer{}
			c.etcdLock = &EtcdLock{}
			c.isOuterSingletonAlign = true
			var mu sync.Mutex
			sent := map[*kafka.Writer][]outerNoticeKey{}
			fail := true
			c.writeOuter = func(w *kafka.Writer, n *types.OuterBlockChangeNotification) error {
				mu.Lock()
				defer mu.Unlock()
				if fail && !n.IsFork && n.Hash == blocks[1].Hash && ((w == c.outerVersionNewBlockWriter) == failVersion) {
					return errors.New("one destination failed")
				}
				sent[w] = append(sent[w], outerNoticeKey{hash: n.Hash, isFork: n.IsFork})
				return nil
			}
			n := &types.BlockChangeNotification{DropBlocks: old, NewBlocks: blocks}
			if c.processNotice(n, nil, scanPosition(12)) {
				t.Fatal("expected partial failure")
			}
			fail = false
			if !c.processNotice(n, nil, scanPosition(12)) {
				t.Fatal("retry failed")
			}
			want := []outerNoticeKey{{hash: old[1].Hash, isFork: true}, {hash: old[0].Hash, isFork: true}, {hash: blocks[0].Hash}, {hash: blocks[1].Hash}}
			for _, w := range []*kafka.Writer{c.outerVersionNewBlockWriter, c.outerSingletonNewBlockWriter} {
				if !slices.Equal(sent[w], want) {
					t.Fatalf("wrong per-topic sequence: %v", sent[w])
				}
			}
		})
	}
}

func TestRestartResumesEachTopicFromItsOwnTail(t *testing.T) {
	for _, short := range []bool{false, true} {
		count := 4
		if short {
			count = 3
		}
		for failAt := 0; failAt < count; failAt++ {
			for _, failVersion := range []bool{false, true} {
				t.Run(fmt.Sprintf("short=%v/fail=%d/version=%v", short, failAt, failVersion), func(t *testing.T) {
					c, m := newRewriteChecker(t, 10)
					old := []types.BlockContext{scanBlock(11), scanBlock(12)}
					publishScanBlocks(t, c, m, old, nil, 11)
					blocks := replayReplacementBlocks()
					if short {
						blocks = blocks[:1]
					}
					for _, b := range blocks {
						m.set(t, c.blockValidationKey(&b), false)
					}
					c.lastWrittenBlockNumber = blocks[len(blocks)-1].BlockNumber
					version, singleton := &kafka.Writer{}, &kafka.Writer{}
					c.outerVersionNewBlockWriter, c.outerSingletonNewBlockWriter = version, singleton
					c.etcdLock = &EtcdLock{}
					c.isOuterSingletonAlign = true
					var mu sync.Mutex
					sent := map[*kafka.Writer][]outerNoticeKey{}
					initial := *c.latestOuterBlockChangeNotification
					tails := map[*kafka.Writer]*types.OuterBlockChangeNotification{version: &initial, singleton: &initial}
					writeFail := true
					c.writeOuter = func(w *kafka.Writer, n *types.OuterBlockChangeNotification) error {
						mu.Lock()
						defer mu.Unlock()
						if len(sent[w]) == failAt && ((w == version) == failVersion) {
							return errors.New("injected one-topic failure")
						}
						sent[w] = append(sent[w], outerNoticeKey{hash: n.Hash, isFork: n.IsFork})
						copy := *n
						tails[w] = &copy
						return nil
					}
					n := &types.BlockChangeNotification{DropBlocks: old, NewBlocks: blocks}
					if c.processNotice(n, nil, scanPosition(12)) {
						t.Fatal("expected failure")
					}
					// New leader starts unaligned and reads different persisted Kafka tails.
					c = &Checker{config: c.config, waitRetry: c.waitRetry, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: tails[version], lastWrittenBlockNumber: blocks[len(blocks)-1].BlockNumber, checkReplicas: func(h uint64) (*ReplicaStateChangeNotification, error) { return readyState(h), nil }, outerVersionNewBlockWriter: version, outerSingletonNewBlockWriter: singleton, etcdLock: &EtcdLock{}}
					reopenForkScan(t, c)
					// A cached old head must not hide a shorter replacement's recovery.
					c.cachedOuterSingleBlockChangeNotification = &initial
					readFail := true
					c.readSingletonTail = func() (*types.OuterBlockChangeNotification, error) {
						if readFail {
							readFail = false
							return nil, errors.New("singleton tail temporarily unavailable")
						}
						return tails[singleton], nil
					}
					c.writeOuter = func(w *kafka.Writer, n *types.OuterBlockChangeNotification) error {
						mu.Lock()
						defer mu.Unlock()
						if w == singleton && writeFail {
							writeFail = false
							return errors.New("singleton alignment write temporarily unavailable")
						}
						sent[w] = append(sent[w], outerNoticeKey{hash: n.Hash, isFork: n.IsFork})
						copy := *n
						tails[w] = &copy
						return nil
					}
					if c.processNotice(n, nil, scanPosition(12)) {
						t.Fatal("expected singleton tail read failure")
					}
					completed := false
					for attempt := 0; attempt < 3; attempt++ {
						if c.processNotice(n, nil, scanPosition(12)) {
							completed = true
							break
						}
					}
					if !completed {
						t.Fatal("restart replay failed")
					}
					if !c.processNotice(n, nil, scanPosition(12)) {
						t.Fatal("duplicate replay failed")
					}
					want := []outerNoticeKey{{hash: old[1].Hash, isFork: true}, {hash: old[0].Hash, isFork: true}}
					for _, b := range blocks {
						want = append(want, outerNoticeKey{hash: b.Hash})
					}
					for _, w := range []*kafka.Writer{version, singleton} {
						if !slices.Equal(sent[w], want) {
							t.Fatalf("topic sequence %v, want %v", sent[w], want)
						}
					}
					if !c.isOuterSingletonAlign || c.forkState.Pending != nil {
						t.Fatal("recovery not complete")
					}
				})
			}
		}
	}
}

// Preserve pre-PR availability: failed old tails must not block new publication.
func TestShortReorgTailFailureRemainsBestEffort(t *testing.T) {
	for _, method := range []string{"GET", "PUT"} {
		t.Run(method, func(t *testing.T) {
			c, m := newRewriteChecker(t, 10)
			old := []types.BlockContext{scanBlock(11), scanBlock(12), scanBlock(13)}
			publishScanBlocks(t, c, m, old, nil, 11)
			blocks := replayReplacementBlocks()[:1]
			m.set(t, c.blockValidationKey(&blocks[0]), false)
			c.lastWrittenBlockNumber = 11
			before := dropRewriteFailures(t)
			m.before = func(r *http.Request) error {
				if r.Method == method && strings.HasSuffix(r.URL.Path, old[2].Hash.String()) {
					return errors.New("permanent old-tail failure")
				}
				return nil
			}
			var sent []outerNoticeKey
			c.writeOuter = func(_ *kafka.Writer, n *types.OuterBlockChangeNotification) error {
				sent = append(sent, outerNoticeKey{hash: n.Hash, isFork: n.IsFork})
				return nil
			}
			n := &types.BlockChangeNotification{DropBlocks: old, NewBlocks: blocks}
			if !c.processNotice(n, nil, scanPosition(12)) {
				t.Fatal("old-tail failure blocked publication")
			}
			if c.forkState.Pending != nil {
				t.Fatal("best-effort tail left notice pending")
			}
			if delta := dropRewriteFailures(t) - before; delta != 1 {
				t.Fatalf("failure delta=%v, want 1", delta)
			}
			if m.isFork(t, c.blockValidationKey(&old[2])) {
				t.Fatal("failed tail unexpectedly repaired")
			}
			if !m.isFork(t, c.blockValidationKey(&old[1])) {
				t.Fatal("failed tail prevented remaining tail repair")
			}
			want := []outerNoticeKey{{hash: old[2].Hash, isFork: true}, {hash: old[1].Hash, isFork: true}, {hash: old[0].Hash, isFork: true}, {hash: blocks[0].Hash}}
			if !slices.Equal(sent, want) {
				t.Fatalf("events=%v, want %v", sent, want)
			}
			// The tail remains broken while subsequent input advances normally.
			next := replayReplacementBlocks()[1:]
			publishScanBlocks(t, c, m, next, nil, 13)
			if c.latestOuterBlockChangeNotification.Hash != next[0].Hash {
				t.Fatal("subsequent head did not advance")
			}
		})
	}
}

func TestRestartReplaysPreviousNoticeAfterSingletonOnlyDrop(t *testing.T) {
	c, m := newRewriteChecker(t, 10)
	old := []types.BlockContext{scanBlock(11), scanBlock(12)}
	publishScanBlocks(t, c, m, old, nil, 11)
	previous := &types.BlockChangeNotification{NewBlocks: old}
	initial := *c.latestOuterBlockChangeNotification
	blocks := replayReplacementBlocks()
	for _, b := range blocks {
		m.set(t, c.blockValidationKey(&b), false)
	}
	c.lastWrittenBlockNumber = 12
	version, singleton := &kafka.Writer{}, &kafka.Writer{}
	c.outerVersionNewBlockWriter, c.outerSingletonNewBlockWriter = version, singleton
	c.etcdLock = &EtcdLock{}
	c.isOuterSingletonAlign = true
	var singletonTail *types.OuterBlockChangeNotification
	c.writeOuter = func(w *kafka.Writer, n *types.OuterBlockChangeNotification) error {
		if w == version {
			return errors.New("version fails before first drop")
		}
		copy := *n
		singletonTail = &copy
		return nil
	}
	reorg := &types.BlockChangeNotification{DropBlocks: old, NewBlocks: blocks}
	if c.processNotice(reorg, nil, scanPosition(12)) || singletonTail == nil || !singletonTail.IsFork {
		t.Fatal("expected singleton-only drop publication")
	}
	// A fresh process can receive the previous notification again after an
	// asynchronous commit or an external offset reset. DB already has the reorg.
	c = &Checker{config: c.config, waitRetry: c.waitRetry, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: &initial, lastWrittenBlockNumber: 12, checkReplicas: func(h uint64) (*ReplicaStateChangeNotification, error) { return readyState(h), nil }, outerVersionNewBlockWriter: version, outerSingletonNewBlockWriter: singleton, etcdLock: &EtcdLock{}}
	reopenForkScan(t, c)
	c.readSingletonTail = func() (*types.OuterBlockChangeNotification, error) { return singletonTail, nil }
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error {
		return errors.New("previous notification must not republish blocks")
	}
	if _, err := c.publishedPrefix(previous, &initial); err == nil {
		t.Fatal("expected previous canonical indexes to be replaced")
	}
	if !c.processNotice(previous, nil, scanPosition(11)) {
		t.Fatal("previous completed notification blocked reorg replay")
	}
	if c.forkState.Pending == nil || c.forkState.Pending.Hash != blocks[1].Hash {
		t.Fatal("previous replay cleared pending replacement")
	}
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { return nil }
	if !c.processNotice(reorg, nil, scanPosition(12)) {
		t.Fatal("unfinished reorg failed to resume")
	}
	if c.forkState.Pending != nil || c.latestOuterBlockChangeNotification.Hash != blocks[1].Hash {
		t.Fatal("replacement publication did not complete")
	}
}

func TestMatchingTopicTailsAlignWithoutHistoricalIndex(t *testing.T) {
	c, _ := newRewriteChecker(t, 10)
	if _, ok, err := db.DB.GetCanonicalHashByNum(10); err != nil || ok {
		t.Fatal("expected rebuilt DB baseline without canonical index")
	}
	c.etcdLock = &EtcdLock{}
	c.isOuterSingletonAlign = false
	c.readSingletonTail = func() (*types.OuterBlockChangeNotification, error) {
		copy := *c.latestOuterBlockChangeNotification
		return &copy, nil
	}
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error {
		t.Fatal("matching topic tails must not republish")
		return nil
	}
	if !c.processNotice(&types.BlockChangeNotification{NewBlocks: []types.BlockContext{scanBlock(10)}}, nil, scanPosition(11)) {
		t.Fatal("rebuilt baseline failed to align")
	}
	if !c.isOuterSingletonAlign {
		t.Fatal("matching tails not aligned")
	}
}

// Returning to a previously forked branch exercises both directions of the flag.
// newRewriteChecker skips wall-clock backoff while preserving retry counts and cancellation.
func newRewriteChecker(t *testing.T, baseline uint64) (*Checker, *memoryScanS3) {
	t.Helper()
	c, m := newScanChecker(t, baseline)
	c.waitRetry = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
	return c, m
}

func prepareHeightRewrite(t *testing.T, canonicalFirst, legacy bool) (*Checker, *memoryScanS3, *types.BlockChangeNotification) {
	t.Helper()
	c, m := newRewriteChecker(t, 10)
	if legacy {
		c.config.Version = ""
		c.config.OuterVersionNewBlockTopic = ""
		c.config.ForkScanLookback = 64
	}
	a := []types.BlockContext{scanBlock(11), scanBlock(12), scanBlock(13)}
	b := replayReplacementBlocks()
	b = append(b, types.BlockContext{BlockNumber: 13, Hash: common.HexToHash("0xab13"), ParentHash: b[1].Hash})
	if !canonicalFirst {
		a, b = b, a
	}
	publishScanBlocks(t, c, m, a, nil, 11)
	publishScanBlocks(t, c, m, b, a, 12)
	return c, m, &types.BlockChangeNotification{DropBlocks: b, NewBlocks: a}
}

func TestHeightRewritePairsWritesBeforeMovingToNextHeight(t *testing.T) {
	for _, canonicalFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("canonicalSortsFirst=%v", canonicalFirst), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, canonicalFirst, false)
			var mu sync.Mutex
			var requests []string
			m.before = func(r *http.Request) error {
				mu.Lock()
				requests = append(requests, r.Method+" "+strings.TrimPrefix(r.URL.Path, "/bucket/"))
				mu.Unlock()
				return nil
			}
			m.afterPut = func() {
				for i := range n.NewBlocks {
					if !m.isFork(t, c.blockValidationKey(&n.NewBlocks[i])) && !m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) {
						t.Fatal("rewrite exposed two false flags")
					}
				}
			}
			var sent []outerNoticeKey
			c.writeOuter = func(_ *kafka.Writer, event *types.OuterBlockChangeNotification) error {
				for i := range n.NewBlocks {
					if m.isFork(t, c.blockValidationKey(&n.NewBlocks[i])) || !m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) {
						t.Fatal("published before all heights were repaired")
					}
				}
				sent = append(sent, outerNoticeKey{hash: event.Hash, isFork: event.IsFork})
				return nil
			}
			if !c.processNotice(n, nil, scanPosition(13)) {
				t.Fatal("switch-back failed")
			}
			var puts []string
			for i, request := range requests {
				if !strings.HasPrefix(request, "PUT ") {
					continue
				}
				if len(puts) < 6 && len(puts)%2 == 0 {
					canonical := "PUT " + c.blockValidationKey(&n.NewBlocks[len(puts)/2])
					if i+1 >= len(requests) || requests[i+1] != canonical {
						t.Fatalf("old-block PUT not immediately followed by canonical PUT: %v", requests[i:])
					}
				}
				puts = append(puts, request)
			}
			var want []string
			for i := range n.NewBlocks {
				want = append(want, "PUT "+c.blockValidationKey(&n.DropBlocks[i]), "PUT "+c.blockValidationKey(&n.NewBlocks[i]))
			}
			if len(puts) < len(want) || !slices.Equal(puts[:len(want)], want) {
				t.Fatalf("PUT order %v, want prefix %v", puts, want)
			}
			var events []outerNoticeKey
			for i := len(n.DropBlocks) - 1; i >= 0; i-- {
				events = append(events, outerNoticeKey{hash: n.DropBlocks[i].Hash, isFork: true})
			}
			for _, b := range n.NewBlocks {
				events = append(events, outerNoticeKey{hash: b.Hash})
			}
			if !slices.Equal(sent, events) {
				t.Fatalf("Kafka order %v, want %v", sent, events)
			}
		})
	}
}

// Simulated crash: discard the Checker and reopen real Pebble, retaining S3 and
// the published Kafka tail. This is not an external-process/Kafka integration test.
func TestHeightRewriteRestartsAfterPartialS3Writes(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for stopAfter := 1; stopAfter <= 6; stopAfter++ {
			t.Run(fmt.Sprintf("legacy=%v/successfulPUTs=%d", legacy, stopAfter), func(t *testing.T) {
				c, m, n := prepareHeightRewrite(t, true, legacy)
				tail := *c.latestOuterBlockChangeNotification
				puts, sent := 0, 0
				crash := errors.New("simulated crash")
				m.afterPut = func() {
					puts++
					if puts == stopAfter {
						panic(crash)
					}
				}
				c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
				func() {
					defer func() {
						if got := recover(); got != crash {
							t.Fatalf("crash = %v, want injected stop", got)
						}
					}()
					c.processNotice(n, nil, scanPosition(13))
				}()
				if sent != 0 || (!legacy && c.forkState.Pending == nil) {
					t.Fatal("partial S3 work must not publish, and main keeps its canonical batch pending")
				}
				for i, b := range n.NewBlocks {
					hash, ok, err := db.DB.GetCanonicalHashByNum(b.BlockNumber)
					if err != nil || !ok || hash != b.Hash {
						t.Fatal("main canonical batch was not installed before paired writes")
					}
					if m.isFork(t, c.blockValidationKey(&b)) != (2*i+2 > stopAfter) || m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) != (2*i+1 <= stopAfter) {
						t.Fatalf("unexpected partial S3 state at height %d", b.BlockNumber)
					}
				}
				m.afterPut = nil
				c = &Checker{config: c.config, waitRetry: c.waitRetry, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: &tail, lastWrittenBlockNumber: 13, checkReplicas: func(h uint64) (*ReplicaStateChangeNotification, error) { return readyState(h), nil }}
				reopenForkScan(t, c)
				if legacy {
					c.scanRecentForkBlocks(context.Background())
				}
				c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
				if !c.processNotice(n, nil, scanPosition(13)) {
					t.Fatal("restart did not resume partial S3 rewrite")
				}
				for i := range n.NewBlocks {
					if m.isFork(t, c.blockValidationKey(&n.NewBlocks[i])) || !m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) {
						t.Fatal("restart did not converge")
					}
				}
				if sent != 6 || (!legacy && c.forkState.Pending != nil) {
					t.Fatal("restart did not finish publication and pending state")
				}
			})
		}
	}
}

func TestHeightRewritePUTFailureCanRetry(t *testing.T) {
	for _, failCanonical := range []bool{false, true} {
		t.Run(fmt.Sprintf("canonicalPUT=%v", failCanonical), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, false)
			failed := n.DropBlocks[0]
			if failCanonical {
				failed = n.NewBlocks[0]
			}
			oldAttempted := false
			m.before = func(r *http.Request) error {
				if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, n.DropBlocks[0].Hash.String()) {
					oldAttempted = true
				}
				if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, n.NewBlocks[0].Hash.String()) && !oldAttempted {
					t.Fatal("canonical attempted before old block")
				}
				if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, failed.Hash.String()) {
					return errors.New("injected PUT failure")
				}
				return nil
			}
			sent := 0
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			before := dropRewriteFailures(t)
			ok := c.processNotice(n, nil, scanPosition(13))
			if ok || sent != 0 || c.forkState.Pending == nil {
				t.Fatal("failed strict PUT changed publication boundary")
			}

			wantDelta := float64(2)
			if failCanonical {
				wantDelta = 0
			}
			if delta := dropRewriteFailures(t) - before; delta != wantDelta {
				t.Fatalf("drop failures=%v want=%v", delta, wantDelta)
			}
			if m.isFork(t, c.blockValidationKey(&n.NewBlocks[0])) != failCanonical || m.isFork(t, c.blockValidationKey(&n.DropBlocks[0])) != failCanonical {
				t.Fatal("unexpected flags after failed PUT")
			}
			m.before = nil
			if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 || c.forkState.Pending != nil {
				t.Fatal("retry failed or duplicated publication")
			}
			if err := c.scanForkBlocksAtHeight(context.Background(), n.NewBlocks[0].BlockNumber); err != nil {
				t.Fatal(err)
			}
			for _, old := range n.DropBlocks {
				if !m.isFork(t, c.blockValidationKey(&old)) {
					t.Fatal("scan did not repair best-effort failure")
				}
			}
		})
	}
}

func TestHeightRewriteIncludesKnownDropOutsidePrefetch(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, true, false)
	prefetched := c.prefetchNewBlocks(n.NewBlocks)
	prefetched.wait()
	for i, block := range n.DropBlocks {
		key := c.blockValidationKey(&block)
		prefetched.blocks[i].keys = slices.DeleteFunc(prefetched.blocks[i].keys, func(k string) bool { return k == key })
	}
	m.afterPut = func() {
		for i := range n.NewBlocks {
			if !m.isFork(t, c.blockValidationKey(&n.NewBlocks[i])) && !m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) {
				t.Fatal("stale prefetch allowed canonical restoration before marking known drop")
			}
		}
	}
	c.prepareNoticeForkRewrites(n.DropBlocks, n.NewBlocks, prefetched.blocks)
	if err := c.rewriteForkBlocksAtSameHeight(n.NewBlocks, prefetched.blocks); err != nil {
		t.Fatal(err)
	}
	for i := range n.NewBlocks {
		if m.isFork(t, c.blockValidationKey(&n.NewBlocks[i])) || !m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) {
			t.Fatal("known drop outside prefetch was not repaired")
		}
	}
}

func TestForkScanWritesForkBeforeRestoringCanonical(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, false, false)
	canonical, fork := n.DropBlocks[0], n.NewBlocks[0]
	m.set(t, c.blockValidationKey(&canonical), true)
	m.set(t, c.blockValidationKey(&fork), false)
	m.afterPut = func() {
		if !m.isFork(t, c.blockValidationKey(&canonical)) && !m.isFork(t, c.blockValidationKey(&fork)) {
			t.Fatal("scanner restored canonical before marking fork")
		}
	}
	if err := c.scanForkBlocksAtHeight(context.Background(), canonical.BlockNumber); err != nil {
		t.Fatal(err)
	}
	if m.isFork(t, c.blockValidationKey(&canonical)) || !m.isFork(t, c.blockValidationKey(&fork)) {
		t.Fatal("scanner did not converge")
	}
}

func TestHeightRewriteMultipleBranchesAndReadFailure(t *testing.T) {
	for _, failRead := range []bool{false, true} {
		t.Run(fmt.Sprintf("forkGETFails=%v", failRead), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, false)
			third := types.BlockContext{BlockNumber: 11, Hash: common.HexToHash("0xab10"), ParentHash: scanHash(10)}
			// Simulate another non-canonical object uploaded with its initial false flag.
			m.set(t, c.blockValidationKey(&third), false)
			m.afterPut = func() {
				if !m.isFork(t, c.blockValidationKey(&n.NewBlocks[0])) &&
					(!m.isFork(t, c.blockValidationKey(&n.DropBlocks[0])) || !m.isFork(t, c.blockValidationKey(&third))) {
					t.Fatal("canonical restored before all other branches were marked fork")
				}
			}
			sent := 0
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if failRead {
				m.before = func(r *http.Request) error {
					if r.Method == "GET" && strings.HasSuffix(r.URL.Path, third.Hash.String()) {
						return errors.New("fork validation unavailable")
					}
					return nil
				}
				if c.processNotice(n, nil, scanPosition(13)) || sent != 0 {
					t.Fatal("failed planning published")
				}
				for i, old := range n.DropBlocks {
					if !m.isFork(t, c.blockValidationKey(&old)) || !m.isFork(t, c.blockValidationKey(&n.NewBlocks[i])) {
						t.Fatal("failed planning did not preserve old-only best-effort writes")
					}
				}
				m.before = nil
			}
			if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
				t.Fatal("multi-branch rewrite did not complete")
			}
			for i, b := range n.NewBlocks {
				if m.isFork(t, c.blockValidationKey(&b)) || !m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) {
					t.Fatal("multi-branch rewrite did not converge")
				}
			}
			if !m.isFork(t, c.blockValidationKey(&third)) {
				t.Fatal("third branch remained canonical")
			}
		})
	}
}

type rewriteS3ClientFunc func(*http.Request) (*http.Response, error)

func (f rewriteS3ClientFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestHeightRewriteRetriesAfterSuccessfulPUTLosesResponse(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, true, false)
	lost := false
	options := c.outerS3Reader.Options()
	options.HTTPClient = rewriteS3ClientFunc(func(r *http.Request) (*http.Response, error) {
		response, err := m.Do(r)
		if err == nil && !lost && r.Method == "PUT" && strings.HasSuffix(r.URL.Path, n.NewBlocks[1].Hash.String()) {
			lost = true
			if err := response.Body.Close(); err != nil {
				return nil, err
			}
			return nil, errors.New("connection lost after S3 accepted canonical PUT")
		}
		return response, err
	})
	c.outerS3Reader = s3.New(options)
	m.afterPut = func() {
		for i := range n.NewBlocks {
			if !m.isFork(t, c.blockValidationKey(&n.NewBlocks[i])) && !m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) {
				t.Fatal("retry after ambiguous PUT exposed two false flags")
			}
		}
	}
	sent := 0
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
	if !c.processNotice(n, nil, scanPosition(13)) || !lost || sent != 6 || c.forkState.Pending != nil {
		t.Fatal("successful PUT with lost response did not recover")
	}
	for i := range n.NewBlocks {
		if m.isFork(t, c.blockValidationKey(&n.NewBlocks[i])) || !m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) {
			t.Fatal("retry after ambiguous PUT did not converge")
		}
	}
}

func dropRewriteFailures(t *testing.T) float64 {
	t.Helper()
	var metric dto.Metric
	if err := metrics.DropBlockRewriteFailures.Write(&metric); err != nil {
		t.Fatal(err)
	}
	return metric.GetCounter().GetValue()
}

func TestHeightRewriteCanonicalIsRestoredAgainByRecheck(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, true, false)
	var mu sync.Mutex
	counts := map[string]int{}
	m.before = func(r *http.Request) error {
		if r.Method == "PUT" {
			mu.Lock()
			counts[r.URL.Path]++
			mu.Unlock()
		}
		return nil
	}
	start := time.Now()
	if !c.processNotice(n, nil, scanPosition(13)) {
		t.Fatal("process failed")
	}
	for _, b := range n.NewBlocks {
		if got := counts["/bucket/"+c.blockValidationKey(&b)]; got != 2 {
			t.Fatalf("canonical height %d PUTs=%d, want 2", b.BlockNumber, got)
		}
	}
	t.Logf("three-height switch-back including post-publish recheck: %v", time.Since(start))
}

func TestHeightRewriteDroppedReadFailureIsCounted(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, true, false)
	before := dropRewriteFailures(t)
	m.before = func(r *http.Request) error {
		if r.Method == "GET" && strings.HasSuffix(r.URL.Path, n.DropBlocks[0].Hash.String()) {
			return errors.New("dropped validation unavailable")
		}
		return nil
	}
	sent := 0
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
	if c.processNotice(n, nil, scanPosition(13)) || sent != 0 {
		t.Fatal("listed old read failure published")
	}
	if delta := dropRewriteFailures(t) - before; delta != 1 {
		t.Fatalf("drop failures delta=%v, want 1", delta)
	}
	m.before = nil
	if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
		t.Fatal("retry failed")
	}
	if delta := dropRewriteFailures(t) - before; delta != 1 {
		t.Fatal("successful retry counted as failure")
	}
	if err := c.scanForkBlocksAtHeight(context.Background(), n.NewBlocks[0].BlockNumber); err != nil {
		t.Fatal(err)
	}
	if !m.isFork(t, c.blockValidationKey(&n.DropBlocks[0])) {
		t.Fatal("scan failed to repair unreadable old block after recovery")
	}
}

func TestMissingUnlistedDropAllowsPublication(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, legacy)
			missingKey := c.blockValidationKey(&n.DropBlocks[0])
			m.mu.Lock()
			delete(m.objects, missingKey)
			m.mu.Unlock()
			before := dropRewriteFailures(t)
			sent := 0
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
				t.Fatal("missing unlisted drop blocked publication")
			}
			if !legacy && c.forkState.Pending != nil {
				t.Fatal("missing old object left notice pending")
			}
			if delta := dropRewriteFailures(t) - before; delta != 1 {
				t.Fatalf("failure delta=%v, want 1", delta)
			}
			for i, b := range n.NewBlocks {
				if m.isFork(t, c.blockValidationKey(&b)) {
					t.Fatal("canonical was not restored")
				}
				if i > 0 && !m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) {
					t.Fatal("existing old block was not marked fork")
				}
			}
			next := types.BlockContext{BlockNumber: 14, Hash: common.HexToHash("0xac14"), ParentHash: n.NewBlocks[2].Hash}
			publishScanBlocks(t, c, m, []types.BlockContext{next}, nil, 14)
			if c.latestOuterBlockChangeNotification.Hash != next.Hash {
				t.Fatal("subsequent head did not advance")
			}
		})
	}
}

func TestUnlistedDropFailuresRemainBestEffort(t *testing.T) {
	for _, method := range []string{"GET", "PUT"} {
		t.Run(method, func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, false)
			for _, block := range n.NewBlocks {
				m.set(t, c.blockValidationKey(&block), false)
			}
			prefetched := c.prefetchNewBlocks(n.NewBlocks)
			prefetched.wait()
			key := c.blockValidationKey(&n.DropBlocks[0])
			prefetched.blocks[0].keys = slices.DeleteFunc(prefetched.blocks[0].keys, func(k string) bool { return k == key })
			m.before = func(r *http.Request) error {
				if r.Method == method && strings.HasSuffix(r.URL.Path, n.DropBlocks[0].Hash.String()) {
					return errors.New("unlisted drop unavailable")
				}
				return nil
			}
			before := dropRewriteFailures(t)
			c.prepareNoticeForkRewrites(n.DropBlocks, n.NewBlocks, prefetched.blocks)
			if err := c.rewriteForkBlocksAtSameHeight(n.NewBlocks, prefetched.blocks); err != nil {
				t.Fatalf("best-effort failure blocked: %v", err)
			}
			if delta := dropRewriteFailures(t) - before; delta != 1 {
				t.Fatalf("failure delta=%v, want 1", delta)
			}
		})
	}
}

func TestHeightRewriteRequestBudget(t *testing.T) {
	for _, back := range []bool{false, true} {
		t.Run(fmt.Sprintf("switchBack=%v", back), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, false)
			if !back {
				for _, b := range n.NewBlocks {
					m.set(t, c.blockValidationKey(&b), false)
				}
			}
			var mu sync.Mutex
			counts := map[string]int{}
			m.before = func(r *http.Request) error {
				mu.Lock()
				defer mu.Unlock()
				kind := r.Method
				if r.URL.Query().Get("list-type") == "2" {
					kind = "LIST"
				}
				counts[kind]++
				return nil
			}
			start := time.Now()
			if !c.processNotice(n, nil, scanPosition(13)) {
				t.Fatal("process failed")
			}
			want := map[string]int{"GET": 12, "LIST": 6, "PUT": 3}
			if back {
				want = map[string]int{"GET": 24, "LIST": 12, "PUT": 9}
			}
			for k, v := range want {
				if counts[k] != v {
					t.Fatalf("requests=%v, want %v", counts, want)
				}
			}
			t.Logf("requests=%v elapsed=%v", counts, time.Since(start))
		})
	}
}

func TestReorgLengthsPreserveCanonicalAndPublicationOrder(t *testing.T) {
	for _, lengths := range [][2]int{{2, 2}, {3, 2}, {2, 3}} {
		for _, back := range []bool{false, true} {
			for _, legacy := range []bool{false, true} {
				name := fmt.Sprintf("old=%d/new=%d/switchBack=%v/legacy=%v", lengths[0], lengths[1], back, legacy)
				t.Run(name, func(t *testing.T) {
					c, m := newRewriteChecker(t, 10)
					if legacy {
						c.config.Version = ""
						c.config.OuterVersionNewBlockTopic = ""
						c.config.ForkScanLookback = 64
					}
					old := make([]types.BlockContext, lengths[0])
					news := make([]types.BlockContext, lengths[1])
					for i := range old {
						old[i] = scanBlock(uint64(11 + i))
					}
					parent := scanHash(10)
					for i := range news {
						news[i] = types.BlockContext{BlockNumber: uint64(11 + i), Hash: common.HexToHash(fmt.Sprintf("0xbb%d", 11+i)), ParentHash: parent}
						parent = news[i].Hash
					}
					publishScanBlocks(t, c, m, old, nil, 11)
					for _, b := range news {
						m.set(t, c.blockValidationKey(&b), back)
					}
					if back {
						m.afterPut = func() {
							for i := 0; i < len(old) && i < len(news); i++ {
								if !m.isFork(t, c.blockValidationKey(&old[i])) && !m.isFork(t, c.blockValidationKey(&news[i])) {
									t.Fatal("canonical restored before old fork mark")
								}
							}
						}
					}
					c.lastWrittenBlockNumber = news[len(news)-1].BlockNumber
					var sent []outerNoticeKey
					c.writeOuter = func(_ *kafka.Writer, n *types.OuterBlockChangeNotification) error {
						sent = append(sent, outerNoticeKey{hash: n.Hash, isFork: n.IsFork})
						return nil
					}
					if !c.processNotice(&types.BlockChangeNotification{DropBlocks: old, NewBlocks: news}, nil, scanPosition(12)) {
						t.Fatal("reorg failed")
					}
					var want []outerNoticeKey
					for i := len(old) - 1; i >= 0; i-- {
						want = append(want, outerNoticeKey{hash: old[i].Hash, isFork: true})
						if !m.isFork(t, c.blockValidationKey(&old[i])) {
							t.Fatal("old block not fork")
						}
					}
					for _, b := range news {
						want = append(want, outerNoticeKey{hash: b.Hash})
						hash, ok, err := db.DB.GetCanonicalHashByNum(b.BlockNumber)
						if err != nil || !ok || hash != b.Hash || m.isFork(t, c.blockValidationKey(&b)) {
							t.Fatal("replacement canonical mismatch")
						}
					}
					for i := len(news); i < len(old); i++ {
						if _, ok, err := db.DB.GetCanonicalHashByNum(old[i].BlockNumber); err != nil || ok {
							t.Fatal("old tail canonical index retained")
						}
					}
					if !slices.Equal(sent, want) {
						t.Fatalf("events=%v, want %v", sent, want)
					}
				})
			}
		}
	}
}

type scopeReadHTTPFunc func(*http.Request) (*http.Response, error)

func (f scopeReadHTTPFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestReorgFailureBoundariesMatchMain(t *testing.T) {
	for _, lengths := range [][2]int{{2, 2}, {3, 2}, {2, 3}} {
		for _, back := range []bool{false, true} {
			for _, fault := range []string{"healthy", "missing", "unlisted-network", "unlisted-403", "unlisted-put", "listed-network"} {
				// Exercise both ambiguous-error classes and listed errors at equal length;
				// repeat the core network/absence cases for both unequal-length directions.
				if lengths[0] != lengths[1] && (fault == "unlisted-403" || fault == "listed-network") {
					continue
				}
				name := fmt.Sprintf("old=%d/new=%d/switchBack=%v/%s", lengths[0], lengths[1], back, fault)
				t.Run(name, func(t *testing.T) {
					c, m := newRewriteChecker(t, 10)
					old := make([]types.BlockContext, lengths[0])
					news := make([]types.BlockContext, lengths[1])
					for i := range old {
						old[i] = scanBlock(uint64(11 + i))
					}
					parent := scanHash(10)
					for i := range news {
						news[i] = types.BlockContext{BlockNumber: uint64(11 + i), Hash: common.HexToHash(fmt.Sprintf("0xbb%d", 11+i)), ParentHash: parent}
						parent = news[i].Hash
					}
					publishScanBlocks(t, c, m, old, nil, 11)
					for _, b := range news {
						m.set(t, c.blockValidationKey(&b), back)
					}
					target := c.blockValidationKey(&old[0])
					if fault == "missing" {
						m.mu.Lock()
						delete(m.objects, target)
						m.mu.Unlock()
					}
					firstList := true
					options := c.outerS3Reader.Options()
					options.HTTPClient = scopeReadHTTPFunc(func(r *http.Request) (*http.Response, error) {
						key := strings.TrimPrefix(r.URL.Path, "/bucket/")
						if r.URL.Query().Get("list-type") == "2" && r.URL.Query().Get("prefix") == c.blockValidationPrefix(11) && firstList {
							firstList = false
							if strings.HasPrefix(fault, "unlisted-") {
								// The old object is absent at prefetch, then appears before its GET.
								m.mu.Lock()
								data := m.objects[target]
								delete(m.objects, target)
								m.mu.Unlock()
								response, err := m.Do(r)
								m.mu.Lock()
								m.objects[target] = data
								m.mu.Unlock()
								return response, err
							}
						}
						if r.Method == "PUT" && key == target && fault == "unlisted-put" {
							return nil, errors.New("injected PUT transport failure")
						}
						if r.Method == "GET" && key == target {
							if fault == "unlisted-network" || fault == "listed-network" {
								return nil, errors.New("injected transport failure")
							}
							if fault == "unlisted-403" {
								return &http.Response{StatusCode: 403, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("<Error><Code>AccessDenied</Code></Error>")), Request: r}, nil
							}
						}
						return m.Do(r)
					})
					c.outerS3Reader = s3.New(options)
					c.lastWrittenBlockNumber = news[len(news)-1].BlockNumber
					sent := 0
					c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
					ok := c.processNotice(&types.BlockChangeNotification{DropBlocks: old, NewBlocks: news}, nil, scanPosition(12))
					want := fault != "listed-network" && !(back && (fault == "unlisted-network" || fault == "unlisted-403" || fault == "unlisted-put"))
					t.Logf("RESULT success=%v events=%d expected=%v", ok, sent, want)
					if ok != want {
						t.Fatalf("success=%v want %v", ok, want)
					}
					if ok && sent != len(old)+len(news) {
						t.Fatalf("events=%d", sent)
					}
					if !ok && sent != 0 {
						t.Fatal("published despite failed strict repair")
					}
					if ok {
						for _, b := range news {
							if m.isFork(t, c.blockValidationKey(&b)) {
								t.Fatal("canonical left true")
							}
						}
						if fault == "healthy" {
							for _, b := range old {
								if !m.isFork(t, c.blockValidationKey(&b)) {
									t.Fatal("old block not fork")
								}
							}
						}
					}
				})
			}
		}
	}
}

func TestListedDropLostPUTResponsesDoNotBlockPublication(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, true, false)
	target := n.DropBlocks[0].Hash.String()
	options := c.outerS3Reader.Options()
	options.HTTPClient = rewriteS3ClientFunc(func(r *http.Request) (*http.Response, error) {
		response, err := m.Do(r)
		if err == nil && r.Method == "PUT" && strings.HasSuffix(r.URL.Path, target) {
			if closeErr := response.Body.Close(); closeErr != nil {
				return nil, closeErr
			}
			return nil, errors.New("every old-block PUT response is lost after success")
		}
		return response, err
	})
	c.outerS3Reader = s3.New(options)
	before := dropRewriteFailures(t)
	sent := 0
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
	if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
		t.Fatal("lost old-block PUT responses blocked a confirmed successful mark")
	}
	if delta := dropRewriteFailures(t) - before; delta != 1 {
		t.Fatalf("failure delta=%v, want 1", delta)
	}
	for i, b := range n.NewBlocks {
		if m.isFork(t, c.blockValidationKey(&b)) || !m.isFork(t, c.blockValidationKey(&n.DropBlocks[i])) {
			t.Fatal("flags did not converge")
		}
	}
}
