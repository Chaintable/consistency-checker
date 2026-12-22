package check

import (
	"errors"
	"slices"
	"testing"

	"github.com/Chaintable/consistency-checker/config"
	"github.com/Chaintable/consistency-checker/db"
	"github.com/Chaintable/pipeline/types"
	"github.com/segmentio/kafka-go"
)

func TestSingletonCacheWaitsUntilVersionCatchesUp(t *testing.T) {
	c, _ := newScanChecker(t, 10)
	c.etcdLock = &EtcdLock{}
	tail := &types.OuterBlockChangeNotification{ChainID: 56, BlockNumber: 20, Hash: scanHash(20)}
	reads := 0
	c.readSingletonTail = func() (*types.OuterBlockChangeNotification, error) {
		reads++
		return tail, nil
	}
	for height := uint64(11); height < 20; height++ {
		b := scanBlock(height)
		c.latestOuterBlockChangeNotification = &types.OuterBlockChangeNotification{ChainID: 56, BlockNumber: height, Hash: b.Hash}
		if !c.alignOuterSingleton(&types.BlockChangeNotification{NewBlocks: []types.BlockContext{b}}) || c.isOuterSingletonAlign {
			t.Fatal("catch-up should continue without declaring alignment")
		}
	}
	if reads != 1 {
		t.Fatalf("catch-up read singleton %d times, want 1", reads)
	}
	// Reaching the cached height must refresh: singleton may have advanced.
	tail = &types.OuterBlockChangeNotification{ChainID: 56, BlockNumber: 21, Hash: scanHash(21)}
	c.latestOuterBlockChangeNotification = &types.OuterBlockChangeNotification{ChainID: 56, BlockNumber: 20, Hash: scanHash(20)}
	if !c.AlignOuterSingleton() || reads != 2 || c.isOuterSingletonAlign {
		t.Fatal("cached height did not trigger a fresh read")
	}
	c.latestOuterBlockChangeNotification = tail
	b := scanBlock(21)
	if !c.alignOuterSingleton(&types.BlockChangeNotification{NewBlocks: []types.BlockContext{b}}) || reads != 3 || !c.isOuterSingletonAlign || c.cachedOuterSingleBlockChangeNotification != nil {
		t.Fatal("matching tails did not finish alignment with one fresh read")
	}
}

func TestSingletonCacheDoesNotTrustDropOrOtherChain(t *testing.T) {
	for _, otherChain := range []bool{false, true} {
		t.Run(map[bool]string{false: "drop", true: "other-chain"}[otherChain], func(t *testing.T) {
			head := &types.OuterBlockChangeNotification{ChainID: 56, BlockNumber: 11, Hash: scanHash(11)}
			cached := &types.OuterBlockChangeNotification{ChainID: 56, BlockNumber: 20, IsFork: true}
			if otherChain {
				cached.ChainID, cached.IsFork = 1, false
			}
			c := &Checker{config: &config.Config{ChainID: 56}, etcdLock: &EtcdLock{}, latestOuterBlockChangeNotification: head, cachedOuterSingleBlockChangeNotification: cached}
			reads := 0
			c.readSingletonTail = func() (*types.OuterBlockChangeNotification, error) {
				reads++
				return nil, errors.New("temporary read failure")
			}
			b := scanBlock(11)
			n := &types.BlockChangeNotification{NewBlocks: []types.BlockContext{b}}
			if c.alignOuterSingleton(n) || reads != 1 || c.cachedOuterSingleBlockChangeNotification != nil {
				t.Fatal("unsafe cache hid a read failure")
			}
			c.readSingletonTail = func() (*types.OuterBlockChangeNotification, error) { reads++; return head, nil }
			if !c.alignOuterSingleton(n) || reads != 2 || !c.isOuterSingletonAlign {
				t.Fatal("retry did not refresh and align")
			}
		})
	}
}

func TestSingletonGenericAlignmentUsesOneFreshRead(t *testing.T) {
	head := &types.OuterBlockChangeNotification{ChainID: 56, BlockNumber: 11, Hash: scanHash(11)}
	c := &Checker{config: &config.Config{ChainID: 56}, etcdLock: &EtcdLock{}, latestOuterBlockChangeNotification: head}
	reads := 0
	c.readSingletonTail = func() (*types.OuterBlockChangeNotification, error) { reads++; return head, nil }
	if !c.AlignOuterSingleton() || reads != 1 || !c.isOuterSingletonAlign {
		t.Fatal("generic alignment did not reuse its fresh read")
	}
}

func TestSingletonCacheClearedOnLeaderRelease(t *testing.T) {
	head := &types.OuterBlockChangeNotification{ChainID: 56, BlockNumber: 11, Hash: scanHash(11)}
	c := &Checker{config: &config.Config{ChainID: 56}, etcdLock: &EtcdLock{}, latestOuterBlockChangeNotification: head, cachedOuterSingleBlockChangeNotification: &types.OuterBlockChangeNotification{ChainID: 56, BlockNumber: 20}}
	c.RevokeChainLeader()
	if c.cachedOuterSingleBlockChangeNotification != nil || c.etcdLock != nil || c.isOuterSingletonAlign {
		t.Fatal("leader release retained alignment state")
	}
	// Simulate reacquisition without contacting etcd; the prior tail is obsolete.
	c.etcdLock = &EtcdLock{}
	reads := 0
	c.readSingletonTail = func() (*types.OuterBlockChangeNotification, error) { reads++; return head, nil }
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { return errors.New("unexpected write") }
	b := scanBlock(11)
	if !c.alignOuterSingleton(&types.BlockChangeNotification{NewBlocks: []types.BlockContext{b}}) || reads != 1 || !c.isOuterSingletonAlign {
		t.Fatal("new leader reused the previous leadership's cached tail")
	}
}

func TestSingletonCacheRetryReadsPartiallyPublishedOrdinaryNotice(t *testing.T) {
	c, _ := newScanChecker(t, 10)
	tail := c.latestOuterBlockChangeNotification
	blocks := []types.BlockContext{scanBlock(11), scanBlock(12)}
	if err := db.DB.WriteBlockInfos(blocks, []int64{1, 2}); err != nil {
		t.Fatal(err)
	}
	c.etcdLock = &EtcdLock{}
	c.latestOuterBlockChangeNotification = &types.OuterBlockChangeNotification{ChainID: 56, BlockNumber: 12, Hash: blocks[1].Hash}
	// Reaching a cached height must read the real tail, not infer delivery.
	c.cachedOuterSingleBlockChangeNotification = c.latestOuterBlockChangeNotification
	reads := 0
	c.readSingletonTail = func() (*types.OuterBlockChangeNotification, error) { reads++; return tail, nil }
	var sent []outerNoticeKey
	fail := true
	c.writeOuter = func(_ *kafka.Writer, n *types.OuterBlockChangeNotification) error {
		if n.Hash == blocks[1].Hash && fail {
			fail = false
			return errors.New("second singleton write failed")
		}
		copy := *n
		tail = &copy
		sent = append(sent, outerNoticeKey{hash: n.Hash, isFork: n.IsFork})
		return nil
	}
	n := &types.BlockChangeNotification{NewBlocks: blocks}
	if c.alignOuterSingleton(n) || reads != 1 || c.isOuterSingletonAlign || c.cachedOuterSingleBlockChangeNotification != nil {
		t.Fatal("partial write failure retained stale alignment state")
	}
	if !c.alignOuterSingleton(n) || reads != 2 || !c.isOuterSingletonAlign {
		t.Fatal("retry did not refresh the tail and complete alignment")
	}
	want := []outerNoticeKey{{hash: blocks[0].Hash}, {hash: blocks[1].Hash}}
	if !slices.Equal(sent, want) {
		t.Fatalf("published sequence %v, want %v", sent, want)
	}
}
