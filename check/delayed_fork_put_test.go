package check

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Chaintable/pipeline/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/segmentio/kafka-go"
)

type finalReviewHTTP func(*http.Request) (*http.Response, error)

func (f finalReviewHTTP) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestPostPublishRepairsDelayedForkPUT(t *testing.T) {
	for _, release := range []bool{false, true} {
		t.Run(fmt.Sprintf("releaseDelayedPUT=%v", release), func(t *testing.T) {
			c, m := newRewriteChecker(t, 10)
			a := []types.BlockContext{scanBlock(11)}
			b := replayReplacementBlocks()[:1]
			publishScanBlocks(t, c, m, a, nil, 11)
			m.set(t, c.blockValidationKey(&b[0]), false)
			c.lastWrittenBlockNumber = 11
			key := c.blockValidationKey(&a[0])
			var delayed *http.Request
			captured := false
			options := c.outerS3Reader.Options()
			options.HTTPClient = finalReviewHTTP(func(r *http.Request) (*http.Response, error) {
				if !captured && r.Method == "PUT" && strings.HasSuffix(r.URL.Path, key) {
					captured = true
					body, err := io.ReadAll(r.Body)
					if err != nil {
						return nil, err
					}
					delayed = r.Clone(context.Background())
					delayed.Body = io.NopCloser(bytes.NewReader(body))
					return nil, errors.New("fork PUT response uncertain; server request still pending")
				}
				return m.Do(r)
			})
			c.outerS3Reader = s3.New(options)
			sent := 0
			switchingBack := false

			c.writeOuter = func(_ *kafka.Writer, event *types.OuterBlockChangeNotification) error {
				sent++
				if release && switchingBack && !event.IsFork && event.Hash == a[0].Hash {
					if delayed == nil {
						t.Fatal("no pending old PUT")
					}
					response, err := m.Do(delayed)
					if err != nil {
						t.Fatal(err)
					}
					if err := response.Body.Close(); err != nil {
						t.Fatal(err)
					}

				}
				return nil
			}
			if !c.processNotice(&types.BlockChangeNotification{DropBlocks: a, NewBlocks: b}, nil, scanPosition(12)) || sent != 2 {
				t.Fatal("first branch switch failed")
			}
			if delayed == nil || !m.isFork(t, key) {
				t.Fatal("initial retry did not mark the old branch")
			}
			switchingBack = true
			if !c.processNotice(&types.BlockChangeNotification{DropBlocks: b, NewBlocks: a}, nil, scanPosition(13)) || sent != 4 {
				t.Fatal("switch-back failed")
			}
			canonicalFork := m.isFork(t, key)
			want := false
			if canonicalFork != want {
				t.Fatal("unexpected post-publication repair result")
			}
			if !c.processNotice(&types.BlockChangeNotification{DropBlocks: b, NewBlocks: a}, nil, scanPosition(13)) || sent != 4 || m.isFork(t, key) != want {
				t.Fatal("completed replay unexpectedly rechecked canonical S3 state")
			}
		})
	}
}

func TestPrePublishRepairsDelayedCanonicalPUT(t *testing.T) {
	for _, restart := range []bool{false, true} {
		for _, mode := range []string{"cached-true", "after-old-put"} {
			for _, release := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/release=%v/restart=%v", mode, release, restart), func(t *testing.T) {
					c, m := newRewriteChecker(t, 10)
					a := []types.BlockContext{scanBlock(11)}
					b := replayReplacementBlocks()[:1]
					publishScanBlocks(t, c, m, a, nil, 11)
					m.set(t, c.blockValidationKey(&b[0]), false)
					c.lastWrittenBlockNumber = 11
					old := c.blockValidationKey(&a[0])
					var delayed *http.Request
					captureCanonical, replaying, released := false, false, false
					sent := 0
					options := c.outerS3Reader.Options()
					options.HTTPClient = scopeReadHTTPFunc(func(r *http.Request) (*http.Response, error) {
						key := strings.TrimPrefix(r.URL.Path, "/bucket/")
						if captureCanonical && delayed == nil && r.Method == "PUT" && key == old {
							body, err := io.ReadAll(r.Body)
							if err != nil {
								return nil, err
							}
							delayed = r.Clone(context.Background())
							delayed.Body = io.NopCloser(bytes.NewReader(body))
							return nil, errors.New("canonical false PUT response uncertain; server request pending")
						}
						if replaying && sent > 0 && r.URL.Query().Get("list-type") == "2" {
							return nil, errors.New("post-publication LIST unavailable")
						}
						response, err := m.Do(r)
						if release && replaying && !released && key == old && ((mode == "cached-true" && r.Method == "GET") || (mode == "after-old-put" && r.Method == "PUT")) {
							released = true
							applied, writeErr := m.Do(delayed)
							if writeErr != nil {
								t.Fatal(writeErr)
							}
							if err := applied.Body.Close(); err != nil {
								t.Fatal(err)
							}
						}
						return response, err
					})
					c.outerS3Reader = s3.New(options)
					ab := &types.BlockChangeNotification{DropBlocks: a, NewBlocks: b}
					ba := &types.BlockChangeNotification{DropBlocks: b, NewBlocks: a}
					if !c.processNotice(ab, nil, scanPosition(12)) {
						t.Fatal("A to B failed")
					}
					captureCanonical = true
					if !c.processNotice(ba, nil, scanPosition(13)) || delayed == nil {
						t.Fatal("B to A did not produce pending canonical false PUT")
					}
					captureCanonical = false
					if mode == "cached-true" {
						c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { return errors.New("Kafka unavailable") }
						if c.processNotice(ab, nil, scanPosition(14)) || !m.isFork(t, old) {
							t.Fatal("failed publication did not leave old marked true")
						}
					} else {
						next := scanBlock(11)
						next.Hash[0] = 0xcd
						m.set(t, c.blockValidationKey(&next), false)
						ab = &types.BlockChangeNotification{DropBlocks: a, NewBlocks: []types.BlockContext{next}}
					}
					if restart {
						c = restartOrderChecker(t, c)
					}
					c.writeOuter = func(*kafka.Writer, *types.OuterBlockChangeNotification) error { sent++; return nil }
					replaying = true
					if !c.processNotice(ab, nil, scanPosition(14)) || sent != 2 {
						t.Fatal("replay did not publish")
					}
					got := m.isFork(t, old)
					want := true
					if got != want {
						t.Fatal("unexpected late canonical PUT repair")
					}
					options.HTTPClient = m
					c.outerS3Reader = s3.New(options)
					if !c.processNotice(ab, nil, scanPosition(14)) || sent != 2 || m.isFork(t, old) != want {
						t.Fatal("completed replay altered result")
					}
				})
			}
		}
	}
}
