package check

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/Chaintable/consistency-checker/db"
	"github.com/Chaintable/pipeline/types"
	"github.com/ethereum/go-ethereum/common"
	"github.com/segmentio/kafka-go"
)

func replayReplacementBlocks() []types.BlockContext {
	return []types.BlockContext{
		{BlockNumber: 11, Hash: common.HexToHash("0xab11"), ParentHash: scanHash(10)},
		{BlockNumber: 12, Hash: common.HexToHash("0xab12"), ParentHash: common.HexToHash("0xab11")},
	}
}

func TestReplaySwitchBackRestoresCanonical(t *testing.T) {
	c, m := newScanChecker(t, 10)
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
						c, m := newScanChecker(t, 10)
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
							c = &Checker{config: c.config, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: &outerTail, lastWrittenBlockNumber: 12, checkReplicas: func(h uint64) (*ReplicaStateChangeNotification, error) { return readyState(h), nil }}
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
			c, m := newScanChecker(t, 10)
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
			c, m := newScanChecker(t, 10)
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
					c, m := newScanChecker(t, 10)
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
					c = &Checker{config: c.config, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: tails[version], lastWrittenBlockNumber: blocks[len(blocks)-1].BlockNumber, checkReplicas: func(h uint64) (*ReplicaStateChangeNotification, error) { return readyState(h), nil }, outerVersionNewBlockWriter: version, outerSingletonNewBlockWriter: singleton, etcdLock: &EtcdLock{}}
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

// Preserve the explicitly deferred CC-03 behavior; this is not its fix.
func TestShortReorgDropFailureRemainsBestEffort(t *testing.T) {
	c, m := newScanChecker(t, 10)
	old := []types.BlockContext{scanBlock(11), scanBlock(12)}
	publishScanBlocks(t, c, m, old, nil, 11)
	blocks := replayReplacementBlocks()[:1]
	m.set(t, c.blockValidationKey(&blocks[0]), false)
	c.lastWrittenBlockNumber = 11
	m.before = func(r *http.Request) error {
		if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, old[1].Hash.String()) {
			return errors.New("drop-tail validation PUT failed")
		}
		return nil
	}
	if !c.processNotice(&types.BlockChangeNotification{DropBlocks: old, NewBlocks: blocks}, nil, scanPosition(12)) {
		t.Fatal("expected existing code to return success despite tail PUT failure")
	}
	if m.isFork(t, c.blockValidationKey(&old[1])) {
		t.Fatal("expected incorrect false left at dropped height 12")
	}
	m.before = nil
	c.config.ForkScanLookback = 64
	c.scanRecentForkBlocks(context.Background())
	if m.isFork(t, c.blockValidationKey(&old[1])) {
		t.Fatal("recent scanner unexpectedly covered height above new tip")
	}
}

func TestRestartReplaysPreviousNoticeAfterSingletonOnlyDrop(t *testing.T) {
	c, m := newScanChecker(t, 10)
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
	c = &Checker{config: c.config, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: &initial, lastWrittenBlockNumber: 12, checkReplicas: func(h uint64) (*ReplicaStateChangeNotification, error) { return readyState(h), nil }, outerVersionNewBlockWriter: version, outerSingletonNewBlockWriter: singleton, etcdLock: &EtcdLock{}}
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
	c, _ := newScanChecker(t, 10)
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
