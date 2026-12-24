package check

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Chaintable/pipeline/types"
	"github.com/Chaintable/pipeline/util"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/segmentio/kafka-go"
)

func TestCanonicalFailureRepairsRemainingDropsBeforeRetry(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, false)
			canonical := c.blockValidationKey(&n.NewBlocks[0])
			laterOld := c.blockValidationKey(&n.DropBlocks[1])
			attempts := 0
			outage := false
			laterReads := 0
			published := false
			m.before = func(r *http.Request) error {
				if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, canonical) {
					attempts++
					if attempts <= 8 {
						outage = true
						return errors.New("first canonical restoration failed")
					}
				}
				if outage && r.Method == "GET" && strings.HasSuffix(r.URL.Path, laterOld) {
					laterReads++
					if laterReads <= 8 {
						return errors.New("later old object transiently unreadable")
					}
				}
				if published && r.URL.Query().Get("list-type") == "2" && r.URL.Query().Get("prefix") == c.blockValidationPrefix(n.NewBlocks[0].BlockNumber) {
					return errors.New("post-publication LIST unavailable")
				}
				return nil
			}
			sent := 0
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; published = true; return nil }
			if c.processNotice(n, nil, scanPosition(13)) || sent != 0 {
				t.Fatal("canonical outage did not block original strict rule")
			}
			repairedBeforeRetry := m.isFork(t, laterOld)
			if restart {
				c = &Checker{config: c.config, waitRetry: c.waitRetry, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: c.latestOuterBlockChangeNotification, lastWrittenBlockNumber: 13, checkReplicas: c.checkReplicas}
				reopenForkScan(t, c)
				c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; published = true; return nil }
			}
			if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
				t.Fatal("replay did not progress under best effort")
			}
			repairedAfterRetry := m.isFork(t, laterOld)
			want := true
			if repairedBeforeRetry != want || repairedAfterRetry != want {
				t.Fatal("unexpected drop repair opportunity")
			}
			m.before = nil
			if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 || m.isFork(t, laterOld) != want {
				t.Fatal("completed replay unexpectedly changed the retained old mark")
			}
			for _, block := range n.NewBlocks {
				if m.isFork(t, c.blockValidationKey(&block)) {
					t.Fatal("canonical remained a fork")
				}
			}
		})
	}
}

func TestRemainingDropFailureContinues(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, true, false)
	canonical := c.blockValidationKey(&n.NewBlocks[0])
	failedOld := c.blockValidationKey(&n.DropBlocks[1])
	lastOld := c.blockValidationKey(&n.DropBlocks[2])
	attempts := map[string]int{}
	m.before = func(r *http.Request) error {
		if r.Method == "PUT" {
			attempts[r.URL.Path]++
			if strings.HasSuffix(r.URL.Path, canonical) || strings.HasSuffix(r.URL.Path, failedOld) {
				return errors.New("write unavailable")
			}
		}
		return nil
	}
	sent := 0
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
	if c.processNotice(n, nil, scanPosition(13)) || sent != 0 {
		t.Fatal("failed canonical published")
	}
	if !m.isFork(t, lastOld) {
		t.Fatal("remaining old was skipped after another old failed")
	}
	for _, b := range n.DropBlocks {
		key := c.blockValidationKey(&b)
		for path, count := range attempts {
			if strings.HasSuffix(path, key) && key != failedOld && count != 1 {
				t.Fatalf("old attempted repeatedly: %s %d", key, count)
			}
		}
	}
	m.before = nil
	if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
		t.Fatal("replay did not recover")
	}
	assertOrderConverged(t, c, m, n)
}

// Exercise replay with the first old read unavailable and the post-publication
// recheck failing before it reaches the affected height.
func TestRemainingDropsRecoverAfterDBFailureOrAbruptStop(t *testing.T) {
	for _, fault := range []string{"db-encoding", "abrupt-stop"} {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/restart=%v", fault, restart), func(t *testing.T) {
				c, m, n := prepareHeightRewrite(t, true, false)
				canonical := c.blockValidationKey(&n.NewBlocks[0])
				laterOld := c.blockValidationKey(&n.DropBlocks[1])
				if fault == "db-encoding" {
					payload, err := util.EncodeToJsonGzip(&types.BlockValidation{ValidationHash: -1, IsFork: true})
					if err != nil {
						t.Fatal(err)
					}
					m.mu.Lock()
					m.objects[canonical] = payload
					m.mu.Unlock()
				}
				stopped, replay, published := false, false, false
				reads, sent := 0, 0
				m.before = func(r *http.Request) error {
					if fault == "abrupt-stop" && !stopped && r.Method == "PUT" && strings.HasSuffix(r.URL.Path, canonical) {
						stopped = true
						panic("stop during canonical PUT")
					}
					if replay && r.Method == "GET" && strings.HasSuffix(r.URL.Path, laterOld) {
						reads++
						if reads <= 8 {
							return errors.New("old read temporarily unavailable")
						}
					}
					if published && r.URL.Query().Get("list-type") == "2" && r.URL.Query().Get("prefix") == c.blockValidationPrefix(11) {
						return errors.New("post-publication LIST unavailable")
					}
					return nil
				}
				writer := func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; published = true; return nil }
				c.writeOuter = writer
				head := c.latestOuterBlockChangeNotification.Hash
				if fault == "abrupt-stop" {
					func() {
						defer func() {
							if got := recover(); got != "stop during canonical PUT" {
								t.Fatalf("stop=%v", got)
							}
						}()
						c.processNotice(n, nil, scanPosition(13))
					}()
					if m.isFork(t, laterOld) {
						t.Fatal("stop occurred after the later old write")
					}
				} else {
					if c.processNotice(n, nil, scanPosition(13)) {
						t.Fatal("DB encoding failure succeeded")
					}
					if !m.isFork(t, laterOld) {
						t.Fatal("DB failure skipped remaining old repair")
					}
					m.set(t, canonical, true)
				}
				if sent != 0 || c.latestOuterBlockChangeNotification.Hash != head {
					t.Fatal("failed notice advanced publication")
				}
				if restart {
					c = &Checker{config: c.config, waitRetry: c.waitRetry, outerS3Reader: c.outerS3Reader, quit: make(chan struct{}), latestOuterBlockChangeNotification: c.latestOuterBlockChangeNotification, lastWrittenBlockNumber: 13, checkReplicas: c.checkReplicas}
					reopenForkScan(t, c)
					c.writeOuter = writer
				}
				replay = true
				if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
					t.Fatal("replay failed")
				}
				if reads <= 8 {
					t.Fatal("height check did not retry the old read")
				}
				assertOrderConverged(t, c, m, n)
				m.before = nil
				if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
					t.Fatal("completed replay published duplicates")
				}
				assertOrderConverged(t, c, m, n)
			})
		}
	}
}

func TestListedDropReadRetryPreservesStrictFailure(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		t.Run(fmt.Sprintf("persistent=%v", persistent), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, false)
			for _, b := range n.NewBlocks {
				m.set(t, c.blockValidationKey(&b), false)
			}
			old := c.blockValidationKey(&n.DropBlocks[0])
			reads, sent := 0, 0
			beforeFailures := dropRewriteFailures(t)
			m.before = func(r *http.Request) error {
				if r.Method == "GET" && strings.HasSuffix(r.URL.Path, old) {
					reads++
					if persistent || reads <= 8 {
						return errors.New("old read unavailable")
					}
				}
				if sent > 0 && r.URL.Query().Get("list-type") == "2" && r.URL.Query().Get("prefix") == c.blockValidationPrefix(11) {
					return errors.New("post-publication LIST unavailable")
				}
				return nil
			}
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			ok := c.processNotice(n, nil, scanPosition(13))
			if ok == persistent || sent != map[bool]int{false: 6, true: 0}[persistent] {
				t.Fatal("listed old failure changed publication boundary")
			}
			want := 10
			if persistent {
				want = 16
			}
			wantFailures := float64(1)
			if persistent {
				wantFailures = 1
			}
			if got := dropRewriteFailures(t) - beforeFailures; got != wantFailures {
				t.Fatalf("drop failures=%v want %v", got, wantFailures)
			}
			if reads != want {
				t.Fatalf("old GETs=%d want %d", reads, want)
			}
			if m.isFork(t, old) == persistent {
				t.Fatal("unexpected old repair result")
			}
			m.before = nil
			if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
				t.Fatal("recovery failed")
			}
			next := scanBlock(14)
			next.ParentHash = n.NewBlocks[2].Hash
			m.set(t, c.blockValidationKey(&next), false)
			c.lastWrittenBlockNumber = 14
			if !c.processNotice(&types.BlockChangeNotification{NewBlocks: []types.BlockContext{next}}, nil, scanPosition(14)) || sent != 7 {
				t.Fatal("following notice did not advance")
			}
		})
	}
}

func TestPlanningFailureRepairsDropReadOnSecondAttempt(t *testing.T) {
	c, m, n := prepareHeightRewrite(t, true, false)
	oldKey := c.blockValidationKey(&n.DropBlocks[0])
	third := n.NewBlocks[0]
	third.Hash[0] = 0xff
	thirdKey := c.blockValidationKey(&third)
	m.set(t, thirdKey, false)
	reads, sent := 0, 0
	m.before = func(r *http.Request) error {
		if r.Method == "GET" && strings.HasSuffix(r.URL.Path, oldKey) {
			reads++
			if reads <= 8 {
				return errors.New("preparation read unavailable")
			}
		}
		if r.Method == "GET" && strings.HasSuffix(r.URL.Path, thirdKey) {
			return errors.New("unknown fork unreadable")
		}
		return nil
	}
	c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
	if c.processNotice(n, nil, scanPosition(13)) || sent != 0 {
		t.Fatal("unknown fork failure published")
	}
	if reads != 9 {
		t.Fatalf("old GETs=%d want 9", reads)
	}
	assertOld := func() {
		for _, old := range n.DropBlocks {
			if !m.isFork(t, c.blockValidationKey(&old)) {
				t.Fatal("failure cleanup lost the recovered old snapshot")
			}
		}
	}
	assertOld()
	for _, b := range n.NewBlocks {
		if !m.isFork(t, c.blockValidationKey(&b)) {
			t.Fatal("failed plan restored canonical")
		}
	}
	m.before = nil
	if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
		t.Fatal("replay failed")
	}
	assertOrderConverged(t, c, m, n)
	if !m.isFork(t, thirdKey) {
		t.Fatal("unknown fork not repaired after recovery")
	}
}

func TestKnownDropRecheckKeepsLISTBoundary(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("lateFalse=%v", late), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, false)
			for _, b := range n.NewBlocks {
				m.set(t, c.blockValidationKey(&b), false)
			}
			old := c.blockValidationKey(&n.DropBlocks[0])
			lists, sent := 0, 0
			released := false
			m.afterPut = func() {
				if late && !released && m.isFork(t, old) {
					released = true
					m.set(t, old, false)
				}
			}
			m.before = func(r *http.Request) error {
				if r.URL.Query().Get("list-type") == "2" && r.URL.Query().Get("prefix") == c.blockValidationPrefix(11) {
					if sent == 0 {
						lists++
					}
					if lists > 1 || sent > 0 {
						return errors.New("subsequent LIST unavailable")
					}
				}
				return nil
			}
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			ok := c.processNotice(n, nil, scanPosition(13))
			if ok == late {
				t.Fatal("unexpected convergence boundary")
			}
			if late {
				if sent != 0 || lists <= 1 {
					t.Fatal("late false repair skipped convergence")
				}
			} else if sent != 6 || lists != 1 {
				t.Fatal("healthy paired write added a LIST prerequisite")
			}
			if !m.isFork(t, old) {
				t.Fatal("old was not repaired")
			}
		})
	}
}

func TestKnownDropRecheckFailureRetriesBeforePublication(t *testing.T) {
	for _, fault := range []string{"GET", "PUT"} {
		t.Run(fault, func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, false)
			for _, b := range n.NewBlocks {
				m.set(t, c.blockValidationKey(&b), false)
			}
			old := c.blockValidationKey(&n.DropBlocks[0])
			reads, puts, sent := 0, 0, 0
			released := false
			m.afterPut = func() {
				if fault == "PUT" && !released && m.isFork(t, old) {
					released = true
					m.set(t, old, false)
				}
			}
			m.before = func(r *http.Request) error {
				if strings.TrimPrefix(r.URL.Path, "/bucket/") == old {
					if r.Method == "GET" {
						reads++
						if fault == "GET" && reads > 1 {
							return errors.New("recheck read unavailable")
						}
					}
					if r.Method == "PUT" {
						puts++
						if fault == "PUT" && puts > 1 {
							return errors.New("recheck write unavailable")
						}
					}
				}
				if sent > 0 && r.URL.Query().Get("list-type") == "2" && r.URL.Query().Get("prefix") == c.blockValidationPrefix(11) {
					return errors.New("post-publication LIST unavailable")
				}
				return nil
			}
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if c.processNotice(n, nil, scanPosition(13)) || sent != 0 {
				t.Fatal("listed old failure published")
			}
			wantReads, wantPuts := 9, 1
			if fault == "PUT" {
				wantReads, wantPuts = 2, 9
			}
			if reads != wantReads || puts != wantPuts {
				t.Fatalf("GET/PUT=%d/%d want %d/%d", reads, puts, wantReads, wantPuts)
			}
			m.before = nil
			if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
				t.Fatal("recovery failed")
			}
			next := scanBlock(14)
			next.ParentHash = n.NewBlocks[2].Hash
			m.set(t, c.blockValidationKey(&next), false)
			c.lastWrittenBlockNumber = 14
			if !c.processNotice(&types.BlockChangeNotification{NewBlocks: []types.BlockContext{next}}, nil, scanPosition(14)) || sent != 7 {
				t.Fatal("following notice blocked")
			}
		})
	}
}

func TestUnlistedDropDoesNotAddRecheckGET(t *testing.T) {
	for _, fork := range []bool{false, true} {
		t.Run(fmt.Sprintf("oldFork=%v", fork), func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, false)
			for _, b := range n.NewBlocks {
				m.set(t, c.blockValidationKey(&b), false)
			}
			old := c.blockValidationKey(&n.DropBlocks[0])
			m.set(t, old, fork)
			first, reads, sent := true, 0, 0
			options := c.outerS3Reader.Options()
			options.HTTPClient = scopeReadHTTPFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Query().Get("list-type") == "2" && r.URL.Query().Get("prefix") == c.blockValidationPrefix(11) {
					if sent > 0 {
						return nil, errors.New("post-publication LIST unavailable")
					}
					if first {
						first = false
						m.mu.Lock()
						data := m.objects[old]
						delete(m.objects, old)
						m.mu.Unlock()
						response, err := m.Do(r)
						m.mu.Lock()
						m.objects[old] = data
						m.mu.Unlock()
						return response, err
					}
				}
				if r.Method == "GET" && strings.TrimPrefix(r.URL.Path, "/bucket/") == old {
					reads++
					if reads > 1 {
						t.Fatal("unlisted drop introduced an extra GET")
					}
				}
				return m.Do(r)
			})
			c.outerS3Reader = s3.New(options)
			c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
			if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 || reads != 1 {
				t.Fatal("unlisted drop changed publication or read budget")
			}
			if !m.isFork(t, old) {
				t.Fatal("unlisted drop was not repaired")
			}
		})
	}
}

func TestKnownDropRecheckUsesRefreshedLIST(t *testing.T) {
	for _, prefetchedOld := range []bool{false, true} {
		for _, refreshedOld := range []bool{false, true} {
			t.Run(fmt.Sprintf("prefetched=%v/refreshed=%v", prefetchedOld, refreshedOld), func(t *testing.T) {
				c, m, n := prepareHeightRewrite(t, true, false)
				for _, b := range n.NewBlocks {
					m.set(t, c.blockValidationKey(&b), false)
				}
				old := c.blockValidationKey(&n.DropBlocks[0])
				canonical := c.blockValidationKey(&n.NewBlocks[0])
				lists, reads, sent := 0, 0, 0
				options := c.outerS3Reader.Options()
				options.HTTPClient = scopeReadHTTPFunc(func(r *http.Request) (*http.Response, error) {
					if r.Method == "GET" && strings.TrimPrefix(r.URL.Path, "/bucket/") == old {
						reads++
					}
					if r.URL.Query().Get("list-type") != "2" || r.URL.Query().Get("prefix") != c.blockValidationPrefix(11) {
						return m.Do(r)
					}
					if sent > 0 {
						return nil, errors.New("post-publication LIST unavailable")
					}
					lists++
					response, err := m.Do(r)
					if err != nil {
						return nil, err
					}
					body, err := io.ReadAll(response.Body)
					response.Body.Close()
					if err != nil {
						return nil, err
					}
					text := string(body)
					remove := func(key string) { text = strings.ReplaceAll(text, "<Contents><Key>"+key+"</Key></Contents>", "") }
					if lists == 1 {
						remove(canonical)
						if !prefetchedOld {
							remove(old)
						}
					} else if !refreshedOld {
						remove(old)
					}
					response.Body = io.NopCloser(strings.NewReader(text))
					return response, nil
				})
				c.outerS3Reader = s3.New(options)
				c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
				if !c.processNotice(n, nil, scanPosition(13)) || sent != 6 {
					t.Fatal("refreshed LIST changed publication")
				}
				wantReads := 1
				if refreshedOld {
					wantReads = 2
				}
				if reads != wantReads || lists != 2 {
					t.Fatalf("GET/LIST=%d/%d want %d/2", reads, lists, wantReads)
				}
				assertOrderConverged(t, c, m, n)
			})
		}
	}
}

func TestCanonicalFailureKeepsDeferredDropRead(t *testing.T) {
	for _, fault := range []string{"healthy", "GET", "PUT"} {
		t.Run(fault, func(t *testing.T) {
			c, m, n := prepareHeightRewrite(t, true, false)
			prefetched := c.prefetchNewBlocks(n.NewBlocks)
			prefetched.wait()
			old := c.blockValidationKey(&n.DropBlocks[0])
			canonical := c.blockValidationKey(&n.NewBlocks[0])
			reads, puts, canonicalPuts := 0, 0, 0
			released := false
			m.afterPut = func() {
				if !released && m.isFork(t, old) {
					released = true
					m.set(t, old, false)
				}
			}
			m.before = func(r *http.Request) error {
				key := strings.TrimPrefix(r.URL.Path, "/bucket/")
				if r.Method == "PUT" && key == canonical {
					canonicalPuts++
					return errors.New("canonical PUT unavailable")
				}
				if key == old {
					if r.Method == "GET" {
						reads++
						if fault == "GET" && reads > 1 {
							return errors.New("drop GET unavailable")
						}
					}
					if r.Method == "PUT" {
						puts++
						if fault == "PUT" && puts > 1 {
							return errors.New("drop PUT unavailable")
						}
					}
				}
				return nil
			}
			c.prepareNoticeForkRewrites(n.DropBlocks, n.NewBlocks, prefetched.blocks)
			_, err := c.rewriteForkBlocksAtHeight(n.NewBlocks[0], prefetched.blocks[0])
			if err == nil || !strings.Contains(err.Error(), n.NewBlocks[0].Hash.String()) || !strings.Contains(err.Error(), "canonical PUT unavailable") {
				t.Fatalf("original canonical error lost: %v", err)
			}
			if canonicalPuts != 8 || reads < 2 {
				t.Fatalf("canonical PUTs=%d old GETs=%d", canonicalPuts, reads)
			}
			if m.isFork(t, old) != (fault == "healthy") {
				t.Fatal("unexpected best-effort old repair")
			}
			c.finishUnattemptedDrops(n.NewBlocks, prefetched.blocks)
			for _, b := range n.DropBlocks[1:] {
				if !m.isFork(t, c.blockValidationKey(&b)) {
					t.Fatal("canonical failure skipped remaining old")
				}
			}
		})
	}
}
