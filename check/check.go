package check

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Chaintable/consistency-checker/metrics"

	"log"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/segmentio/kafka-go"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/Chaintable/consistency-checker/config"
	"github.com/Chaintable/consistency-checker/db"
	"github.com/Chaintable/consistency-checker/nodes"
	"github.com/Chaintable/pipeline/types"
	"github.com/Chaintable/pipeline/util"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type Checker struct {
	sync.Mutex
	innerNewBlockReader                *kafka.Reader
	outerVersionNewBlockWriter         *kafka.Writer
	latestOuterBlockChangeNotification *types.OuterBlockChangeNotification
	outerSingletonNewBlockWriter       *kafka.Writer
	etcdLock                           *EtcdLock
	outerS3Reader                      *s3.Client
	etcdClient                         *clientv3.Client
	config                             *config.Config
	latestWriteEtcd                    time.Time
	latestMsgOffset                    int64
	isOuterSingletonAlign              bool
	// 缓存的outer singleton block，避免重复创建kafka reader
	cachedOuterSingleBlockChangeNotification *types.OuterBlockChangeNotification
	// 副本80%高度
	ReplicaLatestBlockNumber uint64
	// 上次写入etcd的LatestBlockNumber
	lastWrittenBlockNumber uint64
	// 当前正在处理的 inner 通知，以及它已成功投递到各 outer topic 的通知集合：
	// 整条 Process 重试时据此跳过已写成功的目的地，既不重复投递也不漏投递
	currentNotice noticeID
	delivered     map[string]map[outerNoticeKey]struct{}
	quit          chan struct{}
	done          chan struct{}

	// 限制预取 S3 请求的并发数，Checker 级共享，重试的 Process 不会各自再开一组
	prefetchSem chan struct{}

	// Protected by c.Mutex; reorgs also truncate the schedule and active batch.
	forkState          *db.ForkScanState
	forkRecoveryAnchor *db.ForkScanAnchor
	forkRecoveryDrop   bool
	forkAligned        bool
	forkScanWG         sync.WaitGroup
	forkSchedule       forkScanSchedule
	forkBatch          *forkScanBatch

	// 以下函数字段可在测试中替换；readSingletonTail 为 nil 时使用真实读取。
	checkReplicas     func(kafkaLatestBlockNumber uint64) (*ReplicaStateChangeNotification, error)
	writeOuter        func(writer *kafka.Writer, notice *types.OuterBlockChangeNotification) error
	readSingletonTail func() (*types.OuterBlockChangeNotification, error)
}

// s3RetryMaxWait 是单次 S3 读写累计重试等待的上限；退避从 50ms 起步、每次翻倍、封顶 1s。
// writer 的 S3 上传是异步的，对象"还没到"通常只差几十毫秒，固定睡 1s 会白白拖慢整条链路。
const s3RetryMaxWait = 3 * time.Second

const (
	outerVersionDestination   = "version"
	outerSingletonDestination = "singleton"
)

// outerNoticeKey 唯一标识一条 outer 通知：同一个 hash 在 reorg 来回时会先后以 drop(IsFork=true)
// 和 new(IsFork=false) 两种身份出现，所以要连同 IsFork 一起比较。
type outerNoticeKey struct {
	hash   common.Hash
	isFork bool
}

// noticeID 标识一条 inner 通知；同一条消息的多次重试内容相同，不同消息的 new 链尾不同。
type noticeID struct {
	tail      common.Hash
	newCount  int
	dropCount int
}

// beginNotice 在开始处理一条 inner 通知时调用：换了新通知就清空"已投递"记录。
func (c *Checker) beginNotice(n *types.BlockChangeNotification) {
	id := noticeID{tail: n.NewBlocks[len(n.NewBlocks)-1].Hash, newCount: len(n.NewBlocks), dropCount: len(n.DropBlocks)}
	if id != c.currentNotice {
		c.currentNotice = id
		c.delivered = nil
	}
}

func (c *Checker) isDelivered(destination string, key outerNoticeKey) bool {
	_, ok := c.delivered[destination][key]
	return ok
}

func (c *Checker) markDelivered(destination string, key outerNoticeKey) {
	if c.delivered == nil {
		c.delivered = make(map[string]map[outerNoticeKey]struct{})
	}
	if c.delivered[destination] == nil {
		c.delivered[destination] = make(map[outerNoticeKey]struct{})
	}
	c.delivered[destination][key] = struct{}{}
}

func NewChecker(config *config.Config) (*Checker, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	err := db.OpenConsistencyDB(config.ConsistencyDBPath)
	if err != nil {
		log.Printf("open db error %+v", err)
		return nil, err
	}

	outerS3Reader, err := util.NewS3Client(config.OuterS3Region)
	if err != nil {
		log.Printf("create s3 reader error %+v", err)
		return nil, err
	}

	etcdClient, err := clientv3.New(clientv3.Config{
		Endpoints:   config.EtcdEndpoints,
		DialTimeout: 1 * time.Second,
	})
	if err != nil {
		log.Printf("create etcd client error %+v", err)
		return nil, err
	}

	err = nodes.InitFromEtcd(config.ChainID, config.Version, etcdClient)
	if err != nil {
		log.Printf("init from etcd error %+v", err)
		return nil, err
	}

	innerNewBlockReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        config.InnerBrokers,
		Topic:          config.InnerNewBlockTopic,
		GroupID:        config.InnerNewBlockGroupID,
		CommitInterval: time.Duration(config.CommitInterval * int(time.Second)),
	})

	c := &Checker{
		innerNewBlockReader:          innerNewBlockReader,
		outerS3Reader:                outerS3Reader,
		outerSingletonNewBlockWriter: util.NewKafkaWriter(config.OuterBrokers, config.OuterNewBlockTopic),
		etcdClient:                   etcdClient,
		config:                       config,
		quit:                         make(chan struct{}),
		done:                         make(chan struct{}),
		writeOuter:                   util.WriteOuterBlockNotice,
		prefetchSem:                  make(chan struct{}, prefetchConcurrency),
	}
	c.checkReplicas = c.check

	// 版本模式：初始化版本相关的组件
	if config.IsVersionMode() {
		log.Printf("version mode enabled: version=%s, topic=%s", config.Version, config.OuterVersionNewBlockTopic)
		c.outerVersionNewBlockWriter = util.NewKafkaWriter(config.OuterBrokers, config.OuterVersionNewBlockTopic)

		latestOuterVersionBlockChangeNotification, err := GetLastOuterBlockNotice(util.NewKafkaReader(config.OuterBrokers, config.OuterVersionNewBlockTopic, ""))
		if err != nil {
			log.Printf("get last outer block notice error %+v", err)
			return nil, err
		}
		log.Printf("latestOuterVersionBlockChangeNotification %+v", latestOuterVersionBlockChangeNotification)
		c.latestOuterBlockChangeNotification = latestOuterVersionBlockChangeNotification
	} else {
		// 非版本模式：直接获取 OuterNewBlockTopic 的最新消息
		log.Printf("legacy mode enabled: topic=%s", config.OuterNewBlockTopic)
		latestOuterBlockChangeNotification, err := GetLastOuterBlockNotice(util.NewKafkaReader(config.OuterBrokers, config.OuterNewBlockTopic, ""))
		if err != nil {
			log.Printf("get last outer block notice error %+v", err)
			return nil, err
		}
		log.Printf("latestOuterBlockChangeNotification %+v", latestOuterBlockChangeNotification)
		c.latestOuterBlockChangeNotification = latestOuterBlockChangeNotification
	}

	if err := c.loadForkScan(); err != nil {
		return nil, err
	}
	if config.IsVersionMode() {
		if err := c.InitLeaderFromEtcd(); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *Checker) ChangeToChainLeader() error {
	c.Lock()
	defer c.Unlock()
	if c.etcdLock != nil {
		return nil
	}
	etcdLock := NewLock(
		fmt.Sprintf("%d/outer_block_notice", c.config.ChainID),
		fmt.Sprintf("%d/version", c.config.ChainID),
		c.config.Version,
		c.etcdClient,
		int64(c.config.EtcdLockTTL),
		c.RevokeChainLeader,
	)
	acquired := etcdLock.Acquire()
	if !acquired {
		log.Printf("acquire etcd lock failed")
		return fmt.Errorf("acquire etcd lock failed")
	}
	log.Printf("acquire etcd lock success")
	c.etcdLock = etcdLock
	return nil
}

func (c *Checker) RevokeChainLeader() {
	c.Lock()
	defer c.Unlock()
	if c.etcdLock != nil {
		c.etcdLock.Release()
		log.Printf("release etcd lock success")
		c.etcdLock = nil
		c.isOuterSingletonAlign = false
		c.cachedOuterSingleBlockChangeNotification = nil
	}
}

func (c *Checker) InitLeaderFromEtcd() error {
	outerVersionKey := fmt.Sprintf("%d/version", c.config.ChainID)

	// 初始检查当前版本
	resp, err := c.etcdClient.Get(context.Background(), outerVersionKey)
	if err != nil {
		log.Printf("get outer version from etcd error %+v", err)
		return err
	}

	if len(resp.Kvs) > 0 {
		etcdVersion := string(resp.Kvs[0].Value)
		if etcdVersion == c.config.Version {
			log.Printf("version matches, becoming leader: %s", c.config.Version)
			err := c.ChangeToChainLeader()
			if err != nil {
				return err
			}
		} else {
			log.Printf("version %s, leader version %s, not leader", c.config.Version, etcdVersion)
		}
	} else {
		log.Printf("version key does not exist in etcd: %s", outerVersionKey)
	}

	// 启动 goroutine 周期性检查 version key
	go func() {
		interval := time.Duration(c.config.VersionCheckInterval) * time.Second
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		log.Printf("Starting periodic check for version key: %s (interval: %v)", outerVersionKey, interval)

		for {
			select {
			case <-ticker.C:
				resp, err := c.etcdClient.Get(context.Background(), outerVersionKey)
				if err != nil {
					log.Printf("Failed to get version key: %v", err)
					continue
				}

				if len(resp.Kvs) > 0 {
					currentVersion := string(resp.Kvs[0].Value)
					if currentVersion == c.config.Version {
						// 版本匹配，尝试成为 leader
						if c.etcdLock == nil {
							log.Printf("Version matches, attempting to become leader: %s", c.config.Version)
							if err := c.ChangeToChainLeader(); err != nil {
								log.Printf("Failed to become chain leader: %v", err)
							}
						}
					} else {
						// 版本不匹配，放弃 leader 身份
						if c.etcdLock != nil {
							log.Printf("Version mismatch (expected: %s, got: %s), revoking leader",
								c.config.Version, currentVersion)
							c.RevokeChainLeader()
						}
					}
				} else {
					// version key 不存在，放弃 leader 身份
					if c.etcdLock != nil {
						log.Printf("Version key does not exist, revoking leader")
						c.RevokeChainLeader()
					}
				}

			case <-c.quit:
				log.Printf("Stopping periodic check for version key: %s", outerVersionKey)
				return
			}
		}
	}()

	return nil
}

// Close requests shutdown and waits for Run to release all resources.
func (c *Checker) Close(ctx context.Context) error {
	close(c.quit)

	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Checker) getVersionBlockByHash(hash common.Hash) (*types.BlockContext, error) {
	// 从 outer S3 的 blockfile（key 为 {chainID}/{version}/{hash}）读区块头。
	// 注意：{hash}/block 这个独立 header 对象只存在于 inner bucket，checker 只配了
	// outer bucket，故改用 outer 已有的 blockfile，其 block 段含 height/parent_id/timestamp。
	s3Key := fmt.Sprintf("%d/%s/%s", c.config.ChainID, c.config.Version, hash.String())
	obj, err := c.outerS3Reader.GetObject(
		context.Background(),
		&s3.GetObjectInput{
			Bucket: &c.config.OuterS3Bucket,
			Key:    &s3Key,
		},
	)
	if err != nil {
		return nil, err
	}
	defer obj.Body.Close()
	buf := new(bytes.Buffer)
	buf.ReadFrom(obj.Body)
	blockFile := types.BlockFile{}
	err = util.DecodeFromGzipJson(buf.Bytes(), &blockFile)
	if err != nil {
		return nil, err
	}
	blockCtx := &types.BlockContext{
		BlockNumber: blockFile.Block.Height.Uint64(),
		Hash:        hash,
		ParentHash:  common.HexToHash(blockFile.Block.ParentID),
		Timestamp:   blockFile.Block.Timestamp,
	}
	return blockCtx, nil
}

// GetCommonAncestor 查找两个区块的共同祖先
// 返回: (共同祖先, 本地祖先列表, 远程祖先列表, 错误)
func (c *Checker) GetCommonAncestor(localBlock, remoteBlock *types.BlockContext) (*types.BlockContext, []*types.BlockContext, []*types.BlockContext, error) {
	var localAncestors []*types.BlockContext
	var remoteAncestors []*types.BlockContext

	// 如果 local_block.hash == remote_block.parent_hash，说明 remote 是 local 的直接子节点
	if localBlock.Hash == remoteBlock.ParentHash {
		remoteAncestors = append(remoteAncestors, remoteBlock)
		return localBlock, localAncestors, remoteAncestors, nil
	}

	// 创建副本以避免修改原始数据
	currentLocal := *localBlock
	currentRemote := *remoteBlock

	// 如果 remote_block 的高度大于 local_block，先让 remote_block 往回走，直到两者高度相同
	for currentRemote.BlockNumber > currentLocal.BlockNumber {
		remoteAncestors = append(remoteAncestors, &types.BlockContext{
			BlockNumber: currentRemote.BlockNumber,
			Hash:        currentRemote.Hash,
			ParentHash:  currentRemote.ParentHash,
			Timestamp:   currentRemote.Timestamp,
		})

		parentBlock, err := c.getVersionBlockByHash(currentRemote.ParentHash)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to get remote parent block %s: %w", currentRemote.ParentHash.String(), err)
		}
		currentRemote = *parentBlock
	}

	// 两者同时往回走，直到找到相同的 hash（共同祖先）
	for currentLocal.Hash != currentRemote.Hash {
		localAncestors = append(localAncestors, &types.BlockContext{
			BlockNumber: currentLocal.BlockNumber,
			Hash:        currentLocal.Hash,
			ParentHash:  currentLocal.ParentHash,
			Timestamp:   currentLocal.Timestamp,
		})

		localParent, err := c.getVersionBlockByHash(currentLocal.ParentHash)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to get local parent block %s: %w", currentLocal.ParentHash.String(), err)
		}
		currentLocal = *localParent

		remoteAncestors = append(remoteAncestors, &types.BlockContext{
			BlockNumber: currentRemote.BlockNumber,
			Hash:        currentRemote.Hash,
			ParentHash:  currentRemote.ParentHash,
			Timestamp:   currentRemote.Timestamp,
		})

		remoteParent, err := c.getVersionBlockByHash(currentRemote.ParentHash)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to get remote parent block %s: %w", currentRemote.ParentHash.String(), err)
		}
		currentRemote = *remoteParent
	}

	// 共同祖先
	commonAncestor := &types.BlockContext{
		BlockNumber: currentLocal.BlockNumber,
		Hash:        currentLocal.Hash,
		ParentHash:  currentLocal.ParentHash,
		Timestamp:   currentLocal.Timestamp,
	}

	// 反转祖先列表，使其按照从祖先到当前的顺序排列
	slices.Reverse(localAncestors)
	slices.Reverse(remoteAncestors)

	return commonAncestor, localAncestors, remoteAncestors, nil
}

func (c *Checker) getRawValidationByKeyCtx(ctx context.Context, s3Key string) (*types.BlockValidation, error) {
	obj, err := c.outerS3Reader.GetObject(
		ctx,
		&s3.GetObjectInput{
			Bucket: &c.config.OuterS3Bucket,
			Key:    &s3Key,
		},
	)
	if err != nil {
		return nil, err
	}
	defer obj.Body.Close()
	buf := new(bytes.Buffer)
	if _, err := buf.ReadFrom(obj.Body); err != nil {
		return nil, err
	}
	validation := types.BlockValidation{}
	err = util.DecodeFromGzipJson(buf.Bytes(), &validation)
	if err != nil {
		return nil, err
	}
	return &validation, nil
}

// retryWithBackoff 反复执行 fn 直到成功；失败时以 50ms 起步、每次翻倍、封顶 1s 的间隔重试，
// 累计等待达到 maxWait 后返回最后一次错误。收到 quit 或 ctx 取消时立即返回当前错误。
func (c *Checker) retryWithBackoff(ctx context.Context, what string, maxWait time.Duration, fn func() error) error {
	backoff := 50 * time.Millisecond
	var waited time.Duration
	for {
		err := fn()
		if err == nil {
			return nil
		}
		if waited >= maxWait {
			return fmt.Errorf("%s: retries exhausted after %v: %w", what, waited, err)
		}
		if ctx.Err() != nil {
			return err
		}
		log.Printf("%s error, retrying in %v: %+v", what, backoff, err)
		select {
		case <-c.quit:
			return err
		case <-ctx.Done():
			return err
		case <-time.After(backoff):
		}
		waited += backoff
		if backoff < time.Second {
			backoff *= 2
			if backoff > time.Second {
				backoff = time.Second
			}
		}
	}
}

func (c *Checker) getRawValidationByKeyWithReTry(s3Key string) (*types.BlockValidation, error) {
	return c.getRawValidationByKeyWithReTryCtx(context.Background(), s3Key)
}

func (c *Checker) getRawValidationByKeyWithReTryCtx(ctx context.Context, s3Key string) (*types.BlockValidation, error) {
	var validation *types.BlockValidation
	err := c.retryWithBackoff(ctx, "get raw validation "+s3Key, s3RetryMaxWait, func() error {
		var err error
		validation, err = c.getRawValidationByKeyCtx(ctx, s3Key)
		return err
	})
	if err != nil {
		return nil, err
	}
	return validation, nil
}

func (c *Checker) rewriteValidationAtKey(s3Key string, validation *types.BlockValidation) error {
	return c.rewriteValidationAtKeyCtx(context.Background(), s3Key, validation)
}

func (c *Checker) rewriteValidationAtKeyCtx(ctx context.Context, s3Key string, validation *types.BlockValidation) error {
	data, err := util.EncodeToJsonGzip(validation)
	if err != nil {
		return err
	}
	params := &s3.PutObjectInput{
		Bucket: &c.config.OuterS3Bucket,
		Key:    &s3Key,
		Body:   bytes.NewReader(data),
	}
	_, err = c.outerS3Reader.PutObject(ctx, params)
	if err != nil {
		return err
	}
	return nil
}

func (c *Checker) blockValidationPrefix(blockNumber uint64) string {
	if c.config.IsVersionMode() {
		return fmt.Sprintf("%d/%s/%d/", c.config.ChainID, c.config.Version, blockNumber)
	}
	return fmt.Sprintf("%d/%d/", c.config.ChainID, blockNumber)
}

func (c *Checker) blockValidationKey(blockCtx *types.BlockContext) string {
	if c.config.IsVersionMode() {
		return fmt.Sprintf("%d/%s/%d/%s", c.config.ChainID, c.config.Version, blockCtx.BlockNumber, blockCtx.Hash.String())
	}
	return fmt.Sprintf("%d/%d/%s", c.config.ChainID, blockCtx.BlockNumber, blockCtx.Hash.String())
}

func (c *Checker) blockValidationHashFromKey(key string) (string, bool) {
	keyParts := strings.Split(key, "/")
	if c.config.IsVersionMode() {
		if len(keyParts) != 4 {
			return "", false
		}
		return keyParts[3], true
	}
	if len(keyParts) != 3 {
		return "", false
	}
	return keyParts[2], true
}

func (c *Checker) listBlockValidationKeysCtx(ctx context.Context, blockNumber uint64) ([]string, error) {
	prefix := c.blockValidationPrefix(blockNumber)
	var keys []string
	var continuationToken *string

	for {
		// ListObjectsV2 returns at most 1000 keys per page.
		listParams := &s3.ListObjectsV2Input{
			Bucket:            &c.config.OuterS3Bucket,
			Prefix:            &prefix,
			ContinuationToken: continuationToken,
		}

		var resp *s3.ListObjectsV2Output
		err := c.retryWithBackoff(ctx, fmt.Sprintf("list objects at height %d", blockNumber), s3RetryMaxWait, func() error {
			var err error
			resp, err = c.outerS3Reader.ListObjectsV2(ctx, listParams)
			return err
		})
		if err != nil {
			return nil, err
		}

		for _, obj := range resp.Contents {
			if obj.Key != nil {
				keys = append(keys, *obj.Key)
			}
		}

		if resp.IsTruncated == nil || !*resp.IsTruncated {
			return keys, nil
		}
		if resp.NextContinuationToken == nil {
			return nil, fmt.Errorf("list objects at height %d truncated without continuation token", blockNumber)
		}
		continuationToken = resp.NextContinuationToken
	}
}

func (c *Checker) rewriteBlockWithRetry(blockCtx *types.BlockContext, validation *types.BlockValidation) error {
	return c.rewriteValidationAtKeyWithRetry(
		c.blockValidationKey(blockCtx),
		blockCtx.BlockNumber,
		blockCtx.Hash.String(),
		validation,
	)
}

func (c *Checker) rewriteValidationAtKeyWithRetry(s3Key string, blockNumber uint64, hash string, validation *types.BlockValidation) error {
	return c.retryWithBackoff(context.Background(), fmt.Sprintf("rewrite block %s at height %d", hash, blockNumber), s3RetryMaxWait, func() error {
		return c.rewriteValidationAtKey(s3Key, validation)
	})
}

// rewriteDropBlocks 将被drop的块的validation标记为fork。
// 保留原有 best-effort 行为：失败计数告警，继续其他旧尾部，不阻塞新链头。
func (c *Checker) rewriteDropBlocks(dropBlocks []types.BlockContext) {
	for _, block := range dropBlocks {
		blockValidation, err := c.getRawValidationByKeyWithReTry(c.blockValidationKey(&block))
		if err != nil {
			log.Printf("rewrite drop block %s at height %d: get validation error %+v",
				block.Hash.String(), block.BlockNumber, err)
			metrics.DropBlockRewriteFailures.Inc()
			continue
		}
		if blockValidation.IsFork {
			continue
		}
		blockValidation.IsFork = true
		log.Printf("rewrite block %d", block.BlockNumber)
		err = c.rewriteBlockWithRetry(&block, blockValidation)
		if err != nil {
			log.Printf("rewrite drop block %s at height %d error %+v",
				block.Hash.String(), block.BlockNumber, err)
			metrics.DropBlockRewriteFailures.Inc()
			continue
		}
	}
}

// prepareNoticeForkRewrites 在 DB 批次前处理旧尾部、准备已知 drop 的读取缓存。
// 旧尾部在 DB 批次前尽力修复，避免后续严格检查失败时错过修复机会。
// 正常情况下，同高度的 PUT 留到后续阶段连续执行；LIST 失败时仍尝试独立修复旧块。
func (c *Checker) prepareNoticeForkRewrites(dropBlocks, newBlocks []types.BlockContext, prefetched []*blockPrefetch) {
	if len(dropBlocks) == 0 {
		return
	}
	for _, hint := range prefetched {
		if hint.validationErr != nil {
			// Attempt best-effort drop repairs before returning a known validation error.
			c.rewriteDropBlocks(dropBlocks)
			return
		}
	}
	byHeight := make(map[uint64]int, len(newBlocks))
	for i, block := range newBlocks {
		byHeight[block.BlockNumber] = i
	}
	var tail []types.BlockContext
	for _, block := range dropBlocks {
		if _, ok := byHeight[block.BlockNumber]; !ok {
			tail = append(tail, block)
		}
	}
	c.rewriteDropBlocks(tail)
	for _, block := range dropBlocks {
		i, ok := byHeight[block.BlockNumber]
		if !ok {
			continue
		}
		hint := prefetched[i]
		key := c.blockValidationKey(&block)
		hint.dropKey = key
		validation, err := c.getRawValidationByKeyWithReTry(key)
		if err != nil {
			log.Printf("read drop validation %s at height %d: %v", key, block.BlockNumber, err)
			metrics.DropBlockRewriteFailures.Inc()
			// A listed drop gets another best-effort read during the height check.
			// A transient preparation error must not remove that repair opportunity.
			continue
		}
		hint.dropValidation = validation
		if hint.keysErr != nil || hint.keys == nil {
			// A failed LIST must not prevent an independent attempt to repair the known drop.
			// The strict height check retries LIST after the DB commit.
			if !validation.IsFork {
				rewritten := *validation
				rewritten.IsFork = true
				if err := c.rewriteBlockWithRetry(&block, &rewritten); err != nil {
					log.Printf("rewrite drop %s at height %d: %v", key, block.BlockNumber, err)
					metrics.DropBlockRewriteFailures.Inc()
					hint.dropFailed = true
				} else {
					hint.dropValidation = &rewritten
				}
			}
			continue
		}
	}
}

// rewriteForkBlocksAtSameHeight 检查S3中相同高度但不同hash的区块，将其标记为fork, 严格。
// prefetched 是 Process 开头在等副本期间预取的同高度 key 列表与 canonical validation，
// 第一轮直接复用以省掉关键路径上的 S3 往返；若第一轮有改写，后续轮次重新 LIST 确认收敛。
func (c *Checker) rewriteForkBlocksAtSameHeight(newBlocks []types.BlockContext, prefetched []*blockPrefetch) error {
	for i, block := range newBlocks {
		var hint *blockPrefetch
		if i < len(prefetched) {
			hint = prefetched[i]
		}
		for attempt := 0; attempt < 3; attempt++ {
			done, err := c.rewriteForkBlocksAtHeight(block, hint)
			if err != nil {
				return err
			}
			if done {
				break
			}
			if attempt == 2 {
				return fmt.Errorf("rewrite fork blocks at height %d did not converge, canonical hash %s",
					block.BlockNumber, block.Hash.String())
			}
			// Retry fresh S3 state, retaining only this notice's best-effort drop
			// identity. Post-publication checks and scans do not use this exemption.
			if hint != nil && hint.dropKey != "" {
				hint = &blockPrefetch{dropKey: hint.dropKey, dropFailed: hint.dropFailed}
			} else {
				hint = nil
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	return nil
}

// forkRewrite 是一次待执行的 validation 改写：把 key 对应对象的 IsFork 改成 validation.IsFork。
type forkRewrite struct {
	key        string
	hash       string
	validation *types.BlockValidation
	drop       *blockPrefetch
}

// planForkRewrites 读取 S3 并计算某高度上需要改写的 fork 标记：非 canonical 的对象应为 IsFork=true，
// canonical 应为 IsFork=false。不持有 c.Lock，可在巡检里与消息处理并发执行。
// hint 提供预取的 key 列表与 canonical validation：keys 为空时重新 LIST；预取列表里没有 canonical
// （对象可能刚上传）时也会重新 LIST 一次再判定。
func (c *Checker) planForkRewrites(block types.BlockContext, hint *blockPrefetch) ([]forkRewrite, error) {
	return c.planForkRewritesCtx(context.Background(), block, hint)
}

func (c *Checker) planForkRewritesCtx(ctx context.Context, block types.BlockContext, hint *blockPrefetch) ([]forkRewrite, error) {
	canonicalHash := block.Hash.String()
	var keys []string
	var canonicalValidation *types.BlockValidation
	if hint != nil && hint.keysErr == nil {
		keys = hint.keys
		if hint.validationErr == nil {
			canonicalValidation = hint.validation
		}
	}
	listed := false
	if keys == nil {
		var err error
		if keys, err = c.listBlockValidationKeysCtx(ctx, block.BlockNumber); err != nil {
			return nil, err
		}
		listed = true
	}
	hasCanonical := func(keys []string) bool {
		for _, key := range keys {
			if h, ok := c.blockValidationHashFromKey(key); ok && strings.EqualFold(h, canonicalHash) {
				return true
			}
		}
		return false
	}
	if !hasCanonical(keys) && !listed {
		var err error
		if keys, err = c.listBlockValidationKeysCtx(ctx, block.BlockNumber); err != nil {
			return nil, err
		}
	}

	// 已知旧块的独立改写不依赖 LIST，但仅为实际列出的对象补做读取。
	if hint != nil && hint.dropKey != "" && !hint.dropFailed && hint.dropValidation != nil && !hint.dropValidation.IsFork {
		hint.dropReadPending = slices.Contains(keys, hint.dropKey)
		if !hint.dropReadPending {
			keys = append(keys, hint.dropKey)
		}
	}

	var plan []forkRewrite
	var canonicalRewrites []forkRewrite
	canonicalFound := false
	for _, key := range keys {
		existingHashStr, ok := c.blockValidationHashFromKey(key)
		if !ok {
			continue
		}
		isCanonical := strings.EqualFold(existingHashStr, canonicalHash)
		if !isCanonical && hint != nil && key == hint.dropKey && hint.dropFailed {
			continue
		}
		var validation *types.BlockValidation
		if isCanonical {
			canonicalFound = true
			validation = canonicalValidation
		}
		if !isCanonical && hint != nil && key == hint.dropKey && hint.dropValidation != nil && !hint.dropValidation.IsFork {
			validation = hint.dropValidation
		}
		if validation == nil {
			if !isCanonical && hint != nil && key == hint.dropKey {
				hint.dropReadPending = false
			}
			var err error
			validation, err = c.getRawValidationByKeyWithReTryCtx(ctx, key)
			if err != nil {
				if !isCanonical && hint != nil && key == hint.dropKey {
					log.Printf("read drop validation %s at height %d: %v", key, block.BlockNumber, err)
					metrics.DropBlockRewriteFailures.Inc()
					hint.dropFailed = true
					continue
				}
				return nil, fmt.Errorf("get block validation error at height %d, hash %s: %w",
					block.BlockNumber, existingHashStr, err)
			}
		}
		if !isCanonical && hint != nil && key == hint.dropKey {
			hint.dropValidation = validation
		}
		shouldFork := !isCanonical
		if validation.IsFork == shouldFork {
			continue
		}
		rewritten := *validation
		rewritten.IsFork = shouldFork
		rw := forkRewrite{key: key, hash: existingHashStr, validation: &rewritten}
		if hint != nil && key == hint.dropKey && !isCanonical {
			rw.drop = hint
		}
		if isCanonical {
			canonicalRewrites = append(canonicalRewrites, rw)
		} else {
			plan = append(plan, rw)
		}
	}
	if !canonicalFound {
		return nil, fmt.Errorf("canonical block %s at height %d not found in S3",
			canonicalHash, block.BlockNumber)
	}
	// 先尝试非 canonical 的 true，再恢复 canonical false。已知 drop 失败不阻塞后者。
	plan = append(plan, canonicalRewrites...)
	return plan, nil
}

// finishUnattemptedDrops 在失败退出前，利用已读取的数据尽力修复尚未尝试的旧块。
func (c *Checker) finishUnattemptedDrops(blocks []types.BlockContext, hints []*blockPrefetch) {
	for i, hint := range hints {
		if hint == nil || hint.dropAttempted || hint.dropFailed || hint.dropValidation == nil || hint.dropValidation.IsFork {
			continue
		}
		validation := *hint.dropValidation
		validation.IsFork = true
		if err := c.rewriteValidationAtKeyWithRetry(hint.dropKey, blocks[i].BlockNumber, "", &validation); err != nil {
			log.Printf("rewrite remaining drop %s: %v", hint.dropKey, err)
			metrics.DropBlockRewriteFailures.Inc()
			hint.dropFailed = true
			continue
		}
		hint.dropValidation = &validation
	}
}

// applyForkRewrites 执行同高度的 validation 改写计划。
func (c *Checker) applyForkRewrites(block types.BlockContext, plan []forkRewrite) error {
	canonicalHash := block.Hash.String()
	for _, rw := range plan {
		if rw.drop != nil {
			rw.drop.dropAttempted = true
		}
		if err := c.rewriteValidationAtKeyWithRetry(rw.key, block.BlockNumber, rw.hash, rw.validation); err != nil {
			if rw.drop != nil {
				log.Printf("rewrite drop %s at height %d: %v", rw.key, block.BlockNumber, err)
				metrics.DropBlockRewriteFailures.Inc()
				rw.drop.dropFailed = true
				continue
			}
			if err != nil {
				return fmt.Errorf("rewrite block %s at height %d error: %w", rw.hash, block.BlockNumber, err)
			}
		}
		if rw.validation.IsFork {
			log.Printf("found fork block at height %d: existing hash %s, new canonical hash %s",
				block.BlockNumber, rw.hash, canonicalHash)
			log.Printf("successfully marked block %s at height %d as fork",
				rw.hash, block.BlockNumber)
		} else {
			log.Printf("successfully marked block %s at height %d as canonical",
				rw.hash, block.BlockNumber)
		}
	}
	return nil
}

// recheckKnownDrop 补上因复用 false 缓存而推迟的已列出旧块读取。
// 在成对写入尝试后执行，不在两个 PUT 之间插入请求。读取或补写失败均为 best-effort。
// 返回 true 表示读到迟到的 false 后已成功补写，需要继续检查该高度是否收敛。
func (c *Checker) recheckKnownDrop(block types.BlockContext, hint *blockPrefetch) bool {
	if hint == nil || !hint.dropReadPending || !hint.dropAttempted || hint.dropFailed {
		return false
	}
	hint.dropReadPending = false
	validation, err := c.getRawValidationByKeyWithReTry(hint.dropKey)
	if err != nil {
		log.Printf("recheck drop %s at height %d: %v", hint.dropKey, block.BlockNumber, err)
		metrics.DropBlockRewriteFailures.Inc()
		hint.dropFailed = true
		return false
	}
	hint.dropValidation = validation
	if validation.IsFork {
		return false
	}
	rewritten := *validation
	rewritten.IsFork = true
	hash, _ := c.blockValidationHashFromKey(hint.dropKey)
	err = c.applyForkRewrites(block, []forkRewrite{{key: hint.dropKey, hash: hash, validation: &rewritten, drop: hint}})
	return err == nil && !hint.dropFailed
}

// rewriteForkBlocksAtHeight 检查并改写某高度的 fork 标记，返回 done=true 表示无需改写（已收敛）。
func (c *Checker) rewriteForkBlocksAtHeight(block types.BlockContext, hint *blockPrefetch) (bool, error) {
	cachedDrop := hint != nil && hint.dropValidation != nil && !hint.dropValidation.IsFork
	plan, err := c.planForkRewrites(block, hint)
	if err != nil {
		return false, err
	}
	if len(plan) == 0 {
		return true, nil
	}
	err = c.applyForkRewrites(block, plan)
	repairedDrop := c.recheckKnownDrop(block, hint)
	if err != nil {
		return false, err
	}
	// 缓存为 false 的旧块已完成独立改写和必要读取，且 canonical 原本正确时，
	// 不额外引入 LIST。若读取发现迟到写入并补写成功，则继续检查收敛。
	if hint != nil && len(plan) == 1 && plan[0].key == hint.dropKey && plan[0].validation.IsFork &&
		(hint.dropFailed || cachedDrop && !repairedDrop) {
		return true, nil
	}
	return false, nil
}

type ReplicaStateChangeNotification struct {
	LatestBlockNumber *hexutil.Big
	ReplicaStates     []nodes.NodeWithHeight
}

func (c *Checker) check(kafkaLatestBlockNumber uint64) (*ReplicaStateChangeNotification, error) {
	nodeStates := nodes.NodeMap.CheckAll(kafkaLatestBlockNumber, time.Duration(c.config.RpcNodeTimeout)*time.Millisecond)
	if len(nodeStates) == 0 {
		return nil, fmt.Errorf("no node")
	}
	readyNodes := 0
	// 就绪副本的最低高度决定可发布的高度。
	latestBlockNumber := uint64(math.MaxUint64)
	for _, nodeState := range nodeStates {
		if nodeState.StateType == 1 {
			readyNodes++
			latestBlockNumber = min(latestBlockNumber, nodeState.LatestBlockNumber)
		}
	}

	notification := &ReplicaStateChangeNotification{ReplicaStates: nodeStates}
	readyRatio := float64(readyNodes) / float64(len(nodeStates))
	if readyNodes > 0 && readyRatio >= c.config.ReadyRatio {
		notification.LatestBlockNumber = (*hexutil.Big)(new(big.Int).SetUint64(latestBlockNumber))
	} else {
		log.Printf("replicas not ready: %d/%d ready, threshold %.2f", readyNodes, len(nodeStates), c.config.ReadyRatio)
	}
	return notification, nil
}

// waitReplicasReady 每隔 check_interval_ms 轮询一次副本，直到 ready_ratio 比例的副本追上
// kafkaLatestBlockNumber，或累计等待超过 timeout。timeout<=0 时只查一次。
// 副本（leafage）从收到同一条 inner 通知到应用完成通常只要几十毫秒，但尾部会超过固定次数的窗口；
// 与其失败后整条 Process 睡 1s 重来，不如在这里多等几十毫秒。
// 注意 timeout 约束的是轮询循环，每一轮 CheckAll 会等所有节点返回、受 rpc_node_timeout_ms 约束：
// 某个副本 RPC 卡死时一轮仍可能耗到 rpc_node_timeout_ms（与改动前一致）。
func (c *Checker) waitReplicasReady(kafkaLatestBlockNumber uint64, timeout time.Duration) (*ReplicaStateChangeNotification, error) {
	start := time.Now()
	deadline := start.Add(timeout)
	interval := time.Duration(c.config.CheckInterval) * time.Millisecond
	var lastErr error
	var replicaStateChange *ReplicaStateChangeNotification
	for {
		var err error
		replicaStateChange, err = c.checkReplicas(kafkaLatestBlockNumber)
		if err != nil {
			log.Printf("check error %+v", err)
			lastErr = err
		}
		if replicaStateChange != nil && replicaStateChange.LatestBlockNumber != nil {
			return replicaStateChange, nil
		}
		// 每轮 RPC 本身受 rpc_node_timeout_ms 约束（不在这里缩短：把慢节点误判 offline 会连带
		// 从 etcd 摘除），所以只保证不会在过了 deadline 之后再发起新一轮
		if !time.Now().Add(interval).Before(deadline) {
			return replicaStateChange, fmt.Errorf("replicas not ready for block %d after %v: %v",
				kafkaLatestBlockNumber, time.Since(start).Round(time.Millisecond), lastErr)
		}
		select {
		case <-c.quit:
			return replicaStateChange, fmt.Errorf("checker quitting")
		case <-time.After(interval):
		}
	}
}

func (c *Checker) replicaWaitTimeout() time.Duration {
	return time.Duration(c.config.CheckTimeout) * time.Millisecond
}

// CheckAndNotifyEtcd 是空闲时的周期性节点状态刷新。副本通常早已到达该高度，第一次采样就通过；
// 只有节点真的不响应时才会用满窗口——节点要在整个 check_timeout_ms 内持续失败才会被判 offline
// 并从 etcd 摘除，避免一次瞬时抖动就删掉注册。
func (c *Checker) CheckAndNotifyEtcd() bool {
	c.Lock()
	defer c.Unlock()
	return c.checkAndNotify(c.ReplicaLatestBlockNumber, c.replicaWaitTimeout(), false)
}

// checkAndNotify 等副本就绪并把节点状态写入 etcd；record 为 true 时记录副本等待指标（消息路径）。
func (c *Checker) checkAndNotify(kafkaLatestBlockNumber uint64, timeout time.Duration, record bool) bool {
	// 如果副本高度大于kafka最新高度，直接返回(一致性节点后上线)
	if c.ReplicaLatestBlockNumber > kafkaLatestBlockNumber && time.Since(c.latestWriteEtcd) < 1*time.Second {
		return true
	}

	waitStart := time.Now()
	replicaStateChange, err := c.waitReplicasReady(kafkaLatestBlockNumber, timeout)
	if record {
		metrics.ReplicaReadyWait.Observe(time.Since(waitStart).Seconds())
	}
	if err != nil {
		log.Printf("check error %+v", err)
		if record {
			metrics.ReplicaReadyTimeouts.Inc()
		}
		if replicaStateChange != nil {
			c.RemoveOfflineNodesFromEtcd(c.etcdClient, replicaStateChange)
		}
		return false
	}
	if replicaStateChange.LatestBlockNumber != nil {
		c.ReplicaLatestBlockNumber = replicaStateChange.LatestBlockNumber.ToInt().Uint64()
		log.Printf("ReplicaLatestBlockNumber %d", c.ReplicaLatestBlockNumber)
	}
	if replicaStateChange != nil {
		err = c.WriteReplicaStateChangeToEtcd(c.etcdClient, replicaStateChange)
		if err != nil {
			log.Printf("write replica state change error %+v", err)
			return false
		}
	}
	return true
}

func (c *Checker) RemoveOfflineNodesFromEtcd(writer *clientv3.Client, replicaStateChange *ReplicaStateChangeNotification) {
	var err error
	ops := make([]clientv3.Op, 0)
	for _, change := range replicaStateChange.ReplicaStates {
		if change.ChangeType == nodes.DelNode && change.Node.Lease == 0 {
			var nodeKey string
			if c.config.IsVersionMode() {
				nodeKey = fmt.Sprintf("%d/%s/nodes/%s_%d", c.config.ChainID, c.config.Version, change.Address, change.Port)
			} else {
				nodeKey = fmt.Sprintf("%d/nodes/%s_%d", c.config.ChainID, change.Address, change.Port)
			}
			ops = append(ops, clientv3.OpDelete(nodeKey))
			log.Printf("remove offline node from etcd: %s", nodeKey)
		}
	}
	// 如果ops为空，无需提交事务
	if len(ops) == 0 {
		return
	}

	timeout := time.Duration(c.config.EtcdWriteTimeout) * time.Millisecond
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	_, err = c.etcdClient.Txn(ctx).
		Then(ops...).
		Commit()

	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			log.Printf("etcd write timeout: %v", err)
		} else {
			log.Printf("etcd delete error: %v", err)
		}
	}
}

func (c *Checker) WriteReplicaStateChangeToEtcd(writer *clientv3.Client, replicaStateChange *ReplicaStateChangeNotification) error {
	var err error
	ops := make([]clientv3.Op, 0)

	// 只在LatestBlockNumber变化时写入etcd
	if replicaStateChange.LatestBlockNumber != nil {
		currentBlockNumber := replicaStateChange.LatestBlockNumber.ToInt().Uint64()
		if currentBlockNumber != c.lastWrittenBlockNumber {
			type LastBlockBumber struct {
				LatestBlockNumber *hexutil.Big `json:"latestBlockNumber"`
			}

			lastHeight := LastBlockBumber{
				LatestBlockNumber: replicaStateChange.LatestBlockNumber,
			}

			var lastHeightstr []byte
			lastHeightstr, err = json.Marshal(&lastHeight)
			if err != nil {
				return err
			}

			var lastBlockNumberKey string
			if c.config.IsVersionMode() {
				lastBlockNumberKey = fmt.Sprintf("%d/%s/lastBlockNumber", c.config.ChainID, c.config.Version)
			} else {
				lastBlockNumberKey = fmt.Sprintf("%d/lastBlockNumber", c.config.ChainID)
			}
			ops = append(ops, clientv3.OpPut(lastBlockNumberKey, string(lastHeightstr)))
			c.lastWrittenBlockNumber = currentBlockNumber
		}
	}

	for _, change := range replicaStateChange.ReplicaStates {
		if change.ChangeType != nodes.NoChange {
			nodestr, err := json.Marshal(&change.Node)
			if err != nil {
				return err
			}
			var nodeKey string
			if c.config.IsVersionMode() {
				nodeKey = fmt.Sprintf("%d/%s/nodes/%s_%d", c.config.ChainID, c.config.Version, change.Address, change.Port)
			} else {
				nodeKey = fmt.Sprintf("%d/nodes/%s_%d", c.config.ChainID, change.Address, change.Port)
			}
			if change.Node.Lease == 0 {
				if change.ChangeType == nodes.DelNode {
					ops = append(ops, clientv3.OpDelete(nodeKey))
				} else {
					ops = append(ops, clientv3.OpPut(nodeKey, string(nodestr)))
				}
			} else {
				ops = append(ops, clientv3.OpPut(nodeKey, string(nodestr), clientv3.WithLease(clientv3.LeaseID(change.Node.Lease))))
			}
		}
	}

	// 如果ops为空，无需提交事务
	if len(ops) == 0 {
		return nil
	}

	timeout := time.Duration(c.config.EtcdWriteTimeout) * time.Millisecond
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	_, err = c.etcdClient.Txn(ctx).
		Then(ops...).
		Commit()

	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			log.Printf("etcd write timeout: %v", err)
		}
		return err
	}
	c.latestWriteEtcd = time.Now()
	log.Printf("write replica state change to etcd %+v", replicaStateChange)
	return nil
}

// blockPrefetch 是单个新块在等副本期间预取到的 S3 数据。
type blockPrefetch struct {
	validation      *types.BlockValidation
	validationErr   error
	keys            []string
	keysErr         error
	dropKey         string
	dropValidation  *types.BlockValidation
	dropFailed      bool
	dropAttempted   bool
	dropReadPending bool
}

type prefetchResult struct {
	blocks []*blockPrefetch
	wg     sync.WaitGroup
	cancel context.CancelFunc
}

// wait 等全部预取完成（成功路径）
func (p *prefetchResult) wait() {
	p.wg.Wait()
}

// abort 取消仍在进行的预取（失败路径）：不阻塞等待，goroutine 收到取消后自行退出，
// 避免每次 Process 重试都叠加一组新的 S3 请求
func (p *prefetchResult) abort() {
	p.cancel()
}

// prefetchConcurrency 限制并发预取的 S3 请求数（追块时一条通知可能带很多块）
const prefetchConcurrency = 16

// prefetchNewBlocks 并发预取每个新块的 validation 与同高度 key 列表。这两样只依赖消息内容、
// 不依赖副本状态，放在等副本的窗口里并行拉，让关键路径上不再有串行的 S3 往返。
func (c *Checker) prefetchNewBlocks(newBlocks []types.BlockContext) *prefetchResult {
	ctx, cancel := context.WithCancel(context.Background())
	res := &prefetchResult{blocks: make([]*blockPrefetch, len(newBlocks)), cancel: cancel}
	if c.prefetchSem == nil {
		c.prefetchSem = make(chan struct{}, prefetchConcurrency)
	}
	sem := c.prefetchSem
	acquire := func() bool {
		select {
		case sem <- struct{}{}:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for i := range newBlocks {
		pf := &blockPrefetch{}
		res.blocks[i] = pf
		block := newBlocks[i]
		key := c.blockValidationKey(&block)
		res.wg.Add(2)
		go func() {
			defer res.wg.Done()
			if !acquire() {
				pf.validationErr = ctx.Err()
				return
			}
			defer func() { <-sem }()
			pf.validation, pf.validationErr = c.getRawValidationByKeyWithReTryCtx(ctx, key)
		}()
		go func() {
			defer res.wg.Done()
			if !acquire() {
				pf.keysErr = ctx.Err()
				return
			}
			defer func() { <-sem }()
			pf.keys, pf.keysErr = c.listBlockValidationKeysCtx(ctx, block.BlockNumber)
		}()
	}
	return res
}

func (c *Checker) writeBlockInfoToDB(newBlocks []types.BlockContext, prefetched []*blockPrefetch) bool {
	validationHashes := make([]int64, len(newBlocks))
	for i, block := range newBlocks {
		if prefetched[i].validationErr != nil {
			log.Printf("get validation hash for block %d %s error %+v", block.BlockNumber, block.Hash, prefetched[i].validationErr)
			return false
		}
		validationHashes[i] = prefetched[i].validation.ValidationHash
	}

	var err error
	if c.forkState != nil && c.config.ContinuousForkScan() {
		var next *db.ForkScanState
		next, err = db.DB.WriteBlockInfosWithForkScan(newBlocks, validationHashes, c.config.ChainID, c.config.Version, c.forkState)
		if err == nil {
			if next.Generation != c.forkState.Generation {
				c.rewindForkScan(newBlocks[0].BlockNumber, next.Generation)
			}
			c.forkState = next
		}
	} else {
		err = db.DB.WriteBlockInfos(newBlocks, validationHashes)
	}
	if err != nil {
		log.Printf("write block info error %+v", err)
		return false
	}
	return true
}

func (c *Checker) isDuplicateBlockNotification(blockNotice *types.BlockChangeNotification) bool {
	if c.latestOuterBlockChangeNotification != nil {
		if len(blockNotice.DropBlocks) == 0 && len(blockNotice.NewBlocks) == 1 {
			if blockNotice.NewBlocks[0].Hash == c.latestOuterBlockChangeNotification.Hash {
				log.Printf("skip duplicate block notification: hash=%s", blockNotice.NewBlocks[0].Hash)
				return true
			}
		}
	}
	return false
}

// isAlreadyProcessed 判断这条消息是否已被处理过：若本通知的 new 链尾已等于当前
// latest，说明上一次已处理到 WriteNewBlockNotice（outer 已转发、latest 已推进），
// 只是整条 Process 未提交。用于避免 reorg 消息失败重试时重入 msgCheck 死锁。
func (c *Checker) isAlreadyProcessed(blockNotice *types.BlockChangeNotification) bool {
	if c.latestOuterBlockChangeNotification == nil || len(blockNotice.NewBlocks) == 0 {
		return false
	}
	return blockNotice.NewBlocks[len(blockNotice.NewBlocks)-1].Hash == c.latestOuterBlockChangeNotification.Hash
}

func (c *Checker) msgCheck(blockNotice *types.BlockChangeNotification) bool {
	if c.latestOuterBlockChangeNotification != nil {
		if len(blockNotice.DropBlocks) > 0 {
			if blockNotice.DropBlocks[len(blockNotice.DropBlocks)-1].Hash != c.latestOuterBlockChangeNotification.Hash {
				log.Printf("drop block hash is not equal to latest block hash")
				return false
			}
		} else {
			if blockNotice.NewBlocks[0].ParentHash != c.latestOuterBlockChangeNotification.Hash {
				log.Printf("new block parentHash is not equal to latest block hash, blockNotice.NewBlocks %+v, c.latestOuterBlockChangeNotification %+v", blockNotice.NewBlocks, c.latestOuterBlockChangeNotification)
				return false
			}
		}
	}
	return true
}

func (c *Checker) Process(blockNotice *types.BlockChangeNotification, blockTimings map[common.Hash]time.Time) bool {
	return c.processNotice(blockNotice, blockTimings, nil)
}

// publishedPrefix 判断 topic 尾消息是否对应本通知已发布的一段前缀。
// 返回 nil 表示无法识别，交回原有连续性校验；匹配后发现证据矛盾则报错，拒绝猜测恢复。
// 尾消息可能是 drop 事件，不能直接当作当前 canonical 链头。
func (c *Checker) publishedPrefix(n *types.BlockChangeNotification, tail *types.OuterBlockChangeNotification) ([]outerNoticeKey, error) {
	if tail == nil || len(n.NewBlocks) == 0 {
		return nil, nil
	}
	var events []types.OuterBlockChangeNotification
	// 与实际发布顺序一致：旧分支从高到低 drop，新分支从低到高发布。
	for i := len(n.DropBlocks) - 1; i >= 0; i-- {
		b := n.DropBlocks[i]
		events = append(events, types.OuterBlockChangeNotification{Hash: b.Hash, BlockNumber: b.BlockNumber, IsFork: true})
	}
	for _, b := range n.NewBlocks {
		events = append(events, types.OuterBlockChangeNotification{Hash: b.Hash, BlockNumber: b.BlockNumber})
	}
	end := -1
	for i, e := range events {
		// 同一 hash 的 drop/new 含义相反，恢复位置必须同时匹配高度和 IsFork。
		if e.Hash == tail.Hash && e.BlockNumber == tail.BlockNumber && e.IsFork == tail.IsFork {
			end = i
			break
		}
	}
	if end < 0 {
		return nil, nil
	}
	if tail.ChainID != c.config.ChainID {
		return nil, fmt.Errorf("replay tail belongs to another chain")
	}
	seen := make(map[common.Hash]struct{})
	for _, blocks := range [][]types.BlockContext{n.DropBlocks, n.NewBlocks} {
		for _, b := range blocks {
			if _, exists := seen[b.Hash]; exists {
				return nil, fmt.Errorf("duplicate replay block %s", b.Hash)
			}
			seen[b.Hash] = struct{}{}
		}
		for i := 1; i < len(blocks); i++ {
			prev, next := blocks[i-1], blocks[i]
			if prev.BlockNumber == math.MaxUint64 || next.BlockNumber != prev.BlockNumber+1 || next.ParentHash != prev.Hash {
				return nil, fmt.Errorf("non-contiguous replay at height %d", next.BlockNumber)
			}
		}
	}
	if len(n.DropBlocks) > 0 {
		old, replacement := n.DropBlocks[0], n.NewBlocks[0]
		if old.BlockNumber != replacement.BlockNumber || old.ParentHash != replacement.ParentHash {
			return nil, fmt.Errorf("replay branches do not share an ancestor")
		}
	}
	// 新块通知在整批 canonical DB 索引落盘之后发布，必须验证整条新分支。
	// drop 尾消息可能早于本次落盘（例如重启后），不能要求它具有同样的 DB 证据。
	if !tail.IsFork {
		for _, b := range n.NewBlocks {
			hash, ok, err := db.DB.GetCanonicalHashByNum(b.BlockNumber)
			if err != nil {
				return nil, err
			}
			if !ok || hash != b.Hash {
				return nil, fmt.Errorf("replay canonical mismatch at height %d", b.BlockNumber)
			}
		}
	}
	prefix := make([]outerNoticeKey, end+1)
	for i, e := range events[:end+1] {
		prefix[i] = outerNoticeKey{hash: e.Hash, isFork: e.IsFork}
	}
	return prefix, nil
}

func (c *Checker) processNotice(blockNotice *types.BlockChangeNotification, blockTimings map[common.Hash]time.Time, position *db.ForkScanPosition) bool {
	c.Lock()
	defer c.Unlock()
	if len(blockNotice.NewBlocks) == 0 {
		return false
	}
	// 0. 消息校验。两条短路路径不跳过 singleton 对齐：上一轮可能在通知已发出之后、
	//    对齐失败时返回 false，重试时若直接提交，singleton 要等下一条消息才会补齐。
	if c.isDuplicateBlockNotification(blockNotice) {
		return c.prepareForkScan(blockNotice, position) && c.alignOuterSingleton(blockNotice) && c.finishForkScan(position)
	}
	// 幂等短路：本消息 new 链尾已等于 latest，说明上次已处理到 WriteNewBlockNotice
	// 只是整条 Process 未提交（如 reorg 消息后续步骤失败）。对齐后提交前进，避免死锁重试。
	if c.isAlreadyProcessed(blockNotice) {
		log.Printf("msg already processed (latest == newBlocks tail), align and advance")
		return c.prepareForkScan(blockNotice, position) && c.alignOuterSingleton(blockNotice) && c.finishForkScan(position)
	}
	prefix, err := c.publishedPrefix(blockNotice, c.latestOuterBlockChangeNotification)
	if err != nil {
		log.Printf("invalid partial replay: %v", err)
		return false
	}
	// 只为已验证的部分发布放行：此时 latest 已推进，不能再按“尚未开始处理”校验。
	// 未识别出的消息仍走原有 msgCheck，避免放宽普通消息的连续性要求。
	if len(prefix) == 0 && !c.msgCheck(blockNotice) {
		log.Printf("msg check error")
		return false
	}
	if !c.prepareForkScan(blockNotice, position) {
		return false
	}
	c.beginNotice(blockNotice)
	// 启动时的 latest 来自 version topic（旧模式则来自 singleton）。
	// 只标记这个目的地已发送；另一个 topic 可能进度不同，必须独立补齐。
	destination := outerSingletonDestination
	if c.config.IsVersionMode() {
		destination = outerVersionDestination
	}
	for _, key := range prefix {
		c.markDelivered(destination, key)
	}

	start := time.Now()

	// kafka最新高度
	kafkaLatestBlockNumber := blockNotice.NewBlocks[len(blockNotice.NewBlocks)-1].BlockNumber

	dropBlocks := append([]types.BlockContext(nil), blockNotice.DropBlocks...)
	slices.Reverse(dropBlocks)

	newBlocks := blockNotice.NewBlocks

	// 1. 预取 validation 与同高度 key 列表，与下面等副本的过程并行；
	//    失败路径不等它们结束（goroutine 自行收尾，重试时会重新预取）
	prefetched := c.prefetchNewBlocks(newBlocks)

	// 2. 一致性check，等 ready_ratio 比例的副本追上高度
	if !c.checkAndNotify(kafkaLatestBlockNumber, c.replicaWaitTimeout(), true) {
		log.Printf("check and notify error")
		prefetched.abort()
		return false
	}
	prefetched.wait()

	// 3. 在 DB 批次前尽力修复旧尾部，并准备已知 drop 的读取缓存。
	c.prepareNoticeForkRewrites(dropBlocks, newBlocks, prefetched.blocks)

	// 4. 原子更新 canonical 索引与 scan 的 Pending/rewind。
	if !c.writeBlockInfoToDB(newBlocks, prefetched.blocks) {
		log.Printf("write block info to db error")
		c.finishUnattemptedDrops(newBlocks, prefetched.blocks)
		return false
	}

	// 5. 按高度尝试改写 S3：先尝试旧块 true，再恢复 canonical false。
	if err := c.rewriteForkBlocksAtSameHeight(newBlocks, prefetched.blocks); err != nil {
		log.Printf("rewrite fork blocks at same height error %+v", err)
		c.finishUnattemptedDrops(newBlocks, prefetched.blocks)
		return false
	}

	// 6. 发送drop block通知
	if !c.WriteDropBlockNotice(dropBlocks) {
		log.Printf("write drop block notice error")
		return false
	}

	// 7. 发送新块通知
	if !c.WriteNewBlockNotice(newBlocks, blockTimings) {
		log.Printf("write new block notice error")
		return false
	}
	// 本通知已在 authoritative topic 完整发布。若随后 singleton 对齐失败，
	// 下次重试的扫描恢复基准应是这个完整链头，而不是启动时读到的较短前缀。
	if !c.forkAligned && c.forkRecoveryAnchor != nil {
		c.forkRecoveryAnchor = &db.ForkScanAnchor{Height: c.latestOuterBlockChangeNotification.BlockNumber, Hash: c.latestOuterBlockChangeNotification.Hash}
	}

	// 8. 对于从切换成leader的情况，进行topic align
	if !c.alignOuterSingleton(blockNotice) {
		log.Printf("align outer singleton error")
		return false
	}

	if !c.finishForkScan(position) {
		return false
	}
	metrics.ProcessPublishDuration.Observe(time.Since(start).Seconds())

	// 9. 通知已发出，再用一次新鲜的 LIST 复核同高度的 fork 标记：预取的列表是 Process 开头的
	//    快照，等副本期间刚上传的同高度对象不在其中。这一步不在发布的关键路径上，
	//    失败只记录，周期巡检兜底。
	//    复用通知开始时的 canonical validation，并重新 LIST。初始标记为 true 的 canonical
	//    在发布后再次写 false，以保留对期间迟到的 true 写入的修复机会。
	fresh := make([]*blockPrefetch, len(prefetched.blocks))
	for i, pf := range prefetched.blocks {
		fresh[i] = &blockPrefetch{validation: pf.validation, validationErr: pf.validationErr}
	}
	if err := c.rewriteForkBlocksAtSameHeight(newBlocks, fresh); err != nil {
		log.Printf("post-publish fork recheck error %+v", err)
	}
	return true
}

// fetchLatestOuterSingleBlockNotice 获取最新的 outer singleton block 通知
func (c *Checker) fetchLatestOuterSingleBlockNotice() (*types.OuterBlockChangeNotification, error) {
	if c.readSingletonTail != nil {
		return c.readSingletonTail()
	}
	reader := util.NewKafkaReader(c.config.OuterBrokers, c.config.OuterNewBlockTopic, "")
	defer reader.Close()
	return GetLastOuterBlockNotice(reader)
}

// alignNoticeSingleton 在 version 已发完本通知时，按 singleton 自己的尾消息补齐剩余事件。
// 返回的 bool 表示是否适用此恢复路径；true + error 表示需要重试，不能转入通用对齐。
// 不属于本通知的历史尾消息返回 false，继续使用原有的通用对齐逻辑。
func (c *Checker) alignNoticeSingleton(n *types.BlockChangeNotification, tail *types.OuterBlockChangeNotification) (bool, error) {
	head := c.latestOuterBlockChangeNotification
	if tail == nil || head == nil || head.IsFork || len(n.NewBlocks) == 0 || head.Hash != n.NewBlocks[len(n.NewBlocks)-1].Hash {
		return false, nil
	}
	// 两个 topic 已处于同一个完整链头时无需补发，也不要求历史索引仍在。
	// 兼容重建 DB 后直接以当前链头建立扫描基准的场景。
	if !tail.IsFork && tail.ChainID == head.ChainID && tail.BlockNumber == head.BlockNumber && tail.Hash == head.Hash {
		return true, nil
	}
	full, err := c.publishedPrefix(n, head)
	if err != nil {
		// 重启可能先重放上一条已完成的通知，而 DB 已写入下一条 reorg 的新分支。
		// 此时旧通知不再具备前缀恢复证据，交回通用对齐，避免阻塞后续 reorg 重放。
		return false, nil
	}
	if len(full) != len(n.DropBlocks)+len(n.NewBlocks) {
		return true, fmt.Errorf("version tail is not the completed notification")
	}
	prefix, err := c.publishedPrefix(n, tail)
	if err != nil {
		return true, err
	}
	if len(prefix) == 0 {
		// 也允许 singleton 一条都没发：普通增长停在父块，reorg 停在旧分支链头。
		// 其余不相关的尾消息交回通用对齐，不能从本通知开头盲目补发。
		first := n.NewBlocks[0]
		before := !tail.IsFork && tail.ChainID == c.config.ChainID && tail.BlockNumber < math.MaxUint64 && tail.BlockNumber+1 == first.BlockNumber && tail.Hash == first.ParentHash
		if len(n.DropBlocks) > 0 {
			oldHead := n.DropBlocks[len(n.DropBlocks)-1]
			before = !tail.IsFork && tail.ChainID == c.config.ChainID && tail.BlockNumber == oldHead.BlockNumber && tail.Hash == oldHead.Hash
		}
		if !before {
			return false, nil
		}
	}
	blocks := make(map[common.Hash]types.BlockContext)
	for _, list := range [][]types.BlockContext{n.DropBlocks, n.NewBlocks} {
		for _, b := range list {
			blocks[b.Hash] = b
		}
	}
	// 保留原通知顺序、时间戳与 IsFork，只补 singleton 尚未收到的后缀。
	for _, key := range full[len(prefix):] {
		b := blocks[key.hash]
		notice := &types.OuterBlockChangeNotification{ChainID: c.config.ChainID, Hash: b.Hash, BlockNumber: b.BlockNumber, Timestamp: b.Timestamp, IsFork: key.isFork}
		if err := c.writeOuter(c.outerSingletonNewBlockWriter, notice); err != nil {
			return true, err
		}
		c.markDelivered(outerSingletonDestination, key)
	}
	return true, nil
}

// AlignOuterSingleton 保留原有无参入口，使用通用对齐逻辑。
func (c *Checker) AlignOuterSingleton() bool {
	return c.alignOuterSingleton(nil)
}

// alignOuterSingleton 传入当前通知时优先恢复其部分发布；nil 表示使用原有通用对齐。
func (c *Checker) alignOuterSingleton(notice *types.BlockChangeNotification) bool {
	// 无需outer singleton对齐
	if c.etcdLock == nil {
		return true
	}
	// 已经对齐
	if c.isOuterSingletonAlign {
		return true
	}
	// 还没有outer消息
	if c.latestOuterBlockChangeNotification == nil {
		return true
	}
	// 缓存仅用于普通追块时暂缓对齐，不能用于实际补发。reorg 和 drop 尾消息
	// 必须读取真实进度：短 reorg 的替换链头可能低于 singleton 的 drop 高度。
	head, cached := c.latestOuterBlockChangeNotification, c.cachedOuterSingleBlockChangeNotification
	if (notice == nil || len(notice.DropBlocks) == 0) && !head.IsFork &&
		cached != nil && !cached.IsFork && cached.ChainID == c.config.ChainID &&
		head.BlockNumber < cached.BlockNumber {
		return true
	}
	// 达到缓存高度或需要恢复时，每次重试都刷新。后续路径复用本次读取，
	// 并且不保留补发前的尾消息，避免部分写入失败后按旧进度恢复。
	c.cachedOuterSingleBlockChangeNotification = nil
	tail, err := c.fetchLatestOuterSingleBlockNotice()
	if err != nil {
		log.Printf("get last outer singleton block notice error %+v", err)
		return false
	}
	if tail == nil {
		c.isOuterSingletonAlign = true
		return true
	}
	if notice != nil {
		resumed, err := c.alignNoticeSingleton(notice, tail)
		if err != nil {
			log.Printf("resume singleton notification: %v", err)
			return false
		}
		if resumed {
			c.isOuterSingletonAlign = true
			c.cachedOuterSingleBlockChangeNotification = nil
			return true
		}
	}

	if head.BlockNumber < tail.BlockNumber {
		c.cachedOuterSingleBlockChangeNotification = tail
		return true
	}

	err = c.align(head, tail)
	if err != nil {
		log.Printf("align error %+v", err)
		return false
	}
	c.isOuterSingletonAlign = true
	c.cachedOuterSingleBlockChangeNotification = nil // 对齐成功后清除缓存
	log.Printf("align success")
	return true
}

func (c *Checker) align(latestOuterVersionBlockChangeNotification, latestOuterSingleBlockChangeNotification *types.OuterBlockChangeNotification) error {
	if latestOuterVersionBlockChangeNotification.Hash == latestOuterSingleBlockChangeNotification.Hash {
		return nil
	}
	block, err := db.DB.GetBlockInfoByNum(big.NewInt(int64(latestOuterSingleBlockChangeNotification.BlockNumber)))
	if err != nil {
		return fmt.Errorf("failed to get singleton block at height %d: %w", latestOuterSingleBlockChangeNotification.BlockNumber, err)
	}
	if block.ID == latestOuterSingleBlockChangeNotification.Hash {
		// 顺序对齐：singleton 落后，追赶到 version 高度
		for i := latestOuterSingleBlockChangeNotification.BlockNumber + 1; i <= latestOuterVersionBlockChangeNotification.BlockNumber; i++ {
			block, err := db.DB.GetBlockInfoByNum(big.NewInt(int64(i)))
			if err != nil {
				return fmt.Errorf("failed to get block at height %d during alignment: %w", i, err)
			}
			// db 里没有区块时间戳，从 outer blockfile 取，保持与其他路径一致（之前误用了当前时间）
			blockCtx, err := c.getVersionBlockByHash(block.ID)
			if err != nil {
				return fmt.Errorf("failed to get block %s at height %d during alignment: %w", block.ID.String(), i, err)
			}
			b := &types.OuterBlockChangeNotification{
				BlockNumber: block.Height,
				Hash:        block.ID,
				ChainID:     c.config.ChainID,
				Timestamp:   blockCtx.Timestamp,
				IsFork:      block.IsFork,
			}
			err = c.writeOuter(c.outerSingletonNewBlockWriter, b)
			if err != nil {
				return fmt.Errorf("failed to write block notice for height %d (hash: %s): %w", block.Height, block.ID.String(), err)
			}
		}
		log.Printf("aligned singleton by fast forward from height %d to %d",
			latestOuterSingleBlockChangeNotification.BlockNumber,
			latestOuterVersionBlockChangeNotification.BlockNumber)
	} else {
		// fork - 需要找到共同祖先并重新发送区块
		blockA, err := c.getVersionBlockByHash(latestOuterVersionBlockChangeNotification.Hash)
		if err != nil {
			return fmt.Errorf("failed to get version block by hash %s: %w", latestOuterVersionBlockChangeNotification.Hash.String(), err)
		}
		blockB, err := c.getVersionBlockByHash(latestOuterSingleBlockChangeNotification.Hash)
		if err != nil {
			return fmt.Errorf("failed to get singleton block by hash %s: %w", latestOuterSingleBlockChangeNotification.Hash.String(), err)
		}

		// 找到共同祖先
		_, dropBlocks, newBlocks, err := c.GetCommonAncestor(blockB, blockA)
		if err != nil {
			return fmt.Errorf("failed to find common ancestor between singleton %s and version %s: %w",
				latestOuterSingleBlockChangeNotification.Hash.String(),
				latestOuterVersionBlockChangeNotification.Hash.String(),
				err)
		}

		// write drop blocks
		for i, block := range dropBlocks {
			b := &types.OuterBlockChangeNotification{
				BlockNumber: block.BlockNumber,
				Hash:        block.Hash,
				ChainID:     c.config.ChainID,
				Timestamp:   block.Timestamp,
				IsFork:      true,
			}
			err := c.writeOuter(c.outerSingletonNewBlockWriter, b)
			if err != nil {
				return fmt.Errorf("failed to write drop block notice %d/%d (height: %d, hash: %s): %w",
					i+1, len(dropBlocks), block.BlockNumber, block.Hash.String(), err)
			}
		}

		// write new blocks
		for i, block := range newBlocks {
			b := &types.OuterBlockChangeNotification{
				BlockNumber: block.BlockNumber,
				Hash:        block.Hash,
				ChainID:     c.config.ChainID,
				Timestamp:   block.Timestamp,
				IsFork:      false,
			}
			err := c.writeOuter(c.outerSingletonNewBlockWriter, b)
			if err != nil {
				return fmt.Errorf("failed to write new block notice %d/%d (height: %d, hash: %s): %w",
					i+1, len(newBlocks), block.BlockNumber, block.Hash.String(), err)
			}
		}
	}
	return nil
}

// publishOuter 把一条 outer 通知写到该去的 topic：传统模式只有 singleton；版本模式写 version，
// leader 且已对齐时同时写 singleton。目的地互不依赖，并发写以省掉一次串行的 Kafka 往返。
// 任一目的地写失败返回 false，由调用方整条 Process 重试；已写成功的目的地记入 delivered，
// 重试时跳过，因此重试既不会重复投递、也不会漏投递。
//
// observe 在某个目的地写成功时回调，at 是该目的地自己的完成时刻，用于端到端延迟打点。
func (c *Checker) publishOuter(b *types.OuterBlockChangeNotification, observe func(destination string, at time.Time)) bool {
	type target struct {
		destination string
		writer      *kafka.Writer
	}
	var targets []target
	if c.config.IsVersionMode() {
		targets = append(targets, target{outerVersionDestination, c.outerVersionNewBlockWriter})
		if c.etcdLock != nil && c.isOuterSingletonAlign {
			targets = append(targets, target{outerSingletonDestination, c.outerSingletonNewBlockWriter})
		}
	} else {
		targets = append(targets, target{outerSingletonDestination, c.outerSingletonNewBlockWriter})
	}

	key := outerNoticeKey{hash: b.Hash, isFork: b.IsFork}
	errs := make([]error, len(targets))
	doneAt := make([]time.Time, len(targets))
	var wg sync.WaitGroup
	for i, t := range targets {
		if c.isDelivered(t.destination, key) {
			continue
		}
		wg.Add(1)
		go func(i int, t target) {
			defer wg.Done()
			errs[i] = c.writeOuter(t.writer, b)
			doneAt[i] = time.Now()
		}(i, t)
	}
	wg.Wait()

	ok := true
	for i, t := range targets {
		if c.isDelivered(t.destination, key) {
			continue
		}
		if errs[i] != nil {
			log.Printf("write outer %s block notice error at height %d hash %s: %+v", t.destination, b.BlockNumber, b.Hash, errs[i])
			ok = false
			continue
		}
		c.markDelivered(t.destination, key)
		observe(t.destination, doneAt[i])
	}
	return ok
}

func (c *Checker) WriteDropBlockNotice(dropBlocks []types.BlockContext) bool {
	for _, block := range dropBlocks {
		b := &types.OuterBlockChangeNotification{
			BlockNumber: block.BlockNumber,
			Hash:        block.Hash,
			ChainID:     c.config.ChainID,
			Timestamp:   block.Timestamp,
			IsFork:      true,
		}
		if !c.publishOuter(b, func(string, time.Time) {}) {
			return false
		}
	}
	return true
}

func blockEndToEndLatency(now time.Time, hash common.Hash, blockTimings map[common.Hash]time.Time) (time.Duration, string, bool) {
	firstSeenAt, ok := blockTimings[hash]
	if !ok {
		return 0, "missing", false
	}
	latency := now.Sub(firstSeenAt)
	if latency < 0 {
		return 0, "future", false
	}
	return latency, "", true
}

func observeBlockEndToEndLatency(block types.BlockContext, blockTimings map[common.Hash]time.Time, destination string, at time.Time) {
	latency, reason, ok := blockEndToEndLatency(at, block.Hash, blockTimings)
	if !ok {
		metrics.BlockIngressTimingIgnored.WithLabelValues(destination, reason).Inc()
		return
	}
	metrics.BlockIngressToOuterKafkaLatency.WithLabelValues(destination).Observe(latency.Seconds())
}

func (c *Checker) WriteNewBlockNotice(newBlocks []types.BlockContext, blockTimings map[common.Hash]time.Time) bool {
	for _, block := range newBlocks {
		metrics.LatestPushedBlockNumber.Set(float64(block.BlockNumber))
		metrics.LatestPushedBlockTime.Set(float64(block.Timestamp))
		b := &types.OuterBlockChangeNotification{
			BlockNumber: block.BlockNumber,
			Hash:        block.Hash,
			ChainID:     c.config.ChainID,
			Timestamp:   block.Timestamp,
			IsFork:      false,
		}
		if !c.publishOuter(b, func(destination string, at time.Time) {
			observeBlockEndToEndLatency(block, blockTimings, destination, at)
		}) {
			return false
		}
		c.latestOuterBlockChangeNotification = b
	}
	return true
}

func (c *Checker) Run() {
	defer close(c.done)
	defer c.shutdown()

	c.forkScanWG.Add(1)
	go func() { defer c.forkScanWG.Done(); c.runForkScan() }()
	for {
		select {
		case <-c.quit:
			return
		default:
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(c.config.MsgWaitTimeout)*time.Millisecond)
			msg, err := c.innerNewBlockReader.FetchMessage(ctx)
			cancel()

			if err != nil {
				if err == context.DeadlineExceeded {
					// 超时，执行定期节点状态检查
					c.CheckAndNotifyEtcd()
					continue
				}
				log.Printf("fetch message error %+v", err)
				time.Sleep(1 * time.Second)
				continue
			}
			blockNotice := &types.BlockChangeNotification{}
			err = util.DecodeFromGzipJson(msg.Value, blockNotice)
			if err != nil {
				log.Printf("decode message error %+v", err)
				time.Sleep(1 * time.Second)
				continue
			}
			blockTimings := util.DecodeBlockFirstSeenHeaders(msg.Headers)
			for {
				select {
				case <-c.quit:
					return
				default:
				}
				if c.latestMsgOffset != 0 && msg.Offset <= c.latestMsgOffset {
					log.Printf("msg offset %d is same as last offset %d", msg.Offset, c.latestMsgOffset)
					break
				}
				if !c.processNotice(blockNotice, blockTimings, &db.ForkScanPosition{Topic: msg.Topic, Partition: msg.Partition, Offset: msg.Offset}) {
					log.Printf("process error, retrying msg offset %d", msg.Offset)
					time.Sleep(1 * time.Second)
					continue
				} else {
					break
				}
			}
			for {
				select {
				case <-c.quit:
					return
				default:
				}
				err = c.innerNewBlockReader.CommitMessages(context.Background(), msg)
				if err != nil {
					log.Printf("CommitMessages message error %+v", err)
					time.Sleep(1 * time.Second)
					continue
				} else {
					c.latestMsgOffset = msg.Offset
					if msg.Offset%100 == 0 {
						log.Printf("CommitMessages last offset %d, blockNotice %v", msg.Offset, blockNotice)
					}
					break
				}
			}
		}
	}

}

func (c *Checker) shutdown() {
	c.forkScanWG.Wait()
	nodes.NodeMap.StopWatch()
	c.RevokeChainLeader()
	c.innerNewBlockReader.Close()
	if c.outerVersionNewBlockWriter != nil {
		c.outerVersionNewBlockWriter.Close()
	}
	c.outerSingletonNewBlockWriter.Close()
	if err := c.etcdClient.Close(); err != nil {
		log.Printf("close etcd client error %+v", err)
	}
	if db.DB != nil {
		if err := db.DB.Close(); err != nil {
			log.Printf("close consistency db error %+v", err)
		}
	}
}

// 获取最后一个OuterBlockChangeNotification
func GetLastOuterBlockNotice(reader *kafka.Reader) (*types.OuterBlockChangeNotification, error) {
	// 获取 reader 配置信息
	config := reader.Config()
	if len(config.Brokers) == 0 {
		return nil, fmt.Errorf("no brokers configured")
	}

	// 连接到 topic 的 leader broker
	conn, err := kafka.DialLeader(context.Background(), "tcp", config.Brokers[0], config.Topic, 0)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	// 获取低水位
	firstOffset, err := conn.ReadFirstOffset()
	if err != nil {
		return nil, err
	}

	// 获取高水位
	lastOffset, err := conn.ReadLastOffset()
	if err != nil {
		return nil, err
	}

	// 如果高水位和低水位相同，说明 topic 中没有消息
	if firstOffset == lastOffset {
		return nil, nil
	}

	reader.SetOffset(0)
	lag, err := reader.ReadLag(context.Background())
	if err != nil {
		return nil, err
	}
	if lag == 0 {
		return nil, nil
	}

	err = reader.SetOffset(lag - 1)
	if err != nil {
		return nil, err
	}

	msg, err := reader.ReadMessage(context.Background())
	if err != nil {
		return nil, err
	}

	if !bytes.Equal(msg.Key, []byte("NewBlock")) {
		return nil, fmt.Errorf("last message is not NewBlock")
	}

	blockNotice := &types.OuterBlockChangeNotification{}
	err = util.DecodeFromGzipJson(msg.Value, blockNotice)
	if err != nil {
		return nil, err
	}

	return blockNotice, nil
}
