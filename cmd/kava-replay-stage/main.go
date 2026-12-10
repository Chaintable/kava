// kava-replay-stage serves merged v0.28 replay responses to background-tracer.
// Independently replayable, gzip-compressed ranges are stored in a local MinIO bucket.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"sync"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/google/uuid"
	"github.com/hashicorp/golang-lru/simplelru"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

const first = 14136737
const chunk = 32
const blockMode = "onlyblockfile"
const diffMode = "onlystatediff"

type fields = map[string]json.RawMessage
type stage struct {
	writer *rpc.Client
	store  *s3.S3
	bucket string
	cache  *rangeCache
	group  singleflight.Group
	slots  chan struct{}
	last   int
}

// Compressed MinIO size is a poor predictor of retained RPC response memory.
type cachedRows struct {
	rows  []fields
	bytes int
}

type rangeCache struct {
	sync.Mutex
	lru   *simplelru.LRU
	bytes int
	limit int
}

func newRangeCache(limit int) (*rangeCache, error) {
	cache := &rangeCache{limit: limit}
	lru, err := simplelru.NewLRU(128, func(_, value interface{}) { cache.bytes -= value.(cachedRows).bytes })
	if err != nil {
		return nil, err
	}
	cache.lru = lru
	return cache, nil
}

func (c *rangeCache) get(start int) ([]fields, bool) {
	c.Lock()
	defer c.Unlock()
	v, ok := c.lru.Get(start)
	if !ok {
		return nil, false
	}
	return v.(cachedRows).rows, true
}

func (c *rangeCache) add(start int, rows []fields) {
	entry := cachedRows{rows: rows}
	for _, row := range rows {
		for _, v := range row {
			entry.bytes += cap(v)
		}
	}
	c.Lock()
	defer c.Unlock()
	c.lru.Remove(start)
	if entry.bytes > c.limit {
		return
	}
	for c.bytes+entry.bytes > c.limit {
		c.lru.RemoveOldest()
	}
	c.bytes += entry.bytes
	c.lru.Add(start, entry)
}

type identity struct {
	Number     hexutil.Uint64
	Hash       common.Hash
	ParentHash common.Hash
	StateRoot  common.Hash
}
type partial struct {
	Mode       string
	Header     json.RawMessage
	BlockFile  fields `json:"block_file"`
	Validation *int64 `json:"validation_hash"`
	Number     hexutil.Uint64
	Hash       common.Hash
	ParentHash common.Hash   `json:"parent_hash"`
	StateRoot  common.Hash   `json:"state_root"`
	Diff       hexutil.Bytes `json:"state_diff"`
	Contracts  []string      `json:"storage_contracts"`
}

func merge(h int, b, d partial) (fields, error) {
	var header identity
	if err := json.Unmarshal(b.Header, &header); err != nil {
		return nil, err
	}
	if int(header.Number) != h || header.Hash == (common.Hash{}) || header != (identity{d.Number, d.Hash, d.ParentHash, d.StateRoot}) {
		return nil, fmt.Errorf("staged block identity mismatch at %d", h)
	}
	if b.Mode != blockMode || d.Mode != diffMode || len(d.Diff) == 0 || b.Validation == nil || b.BlockFile == nil || d.Contracts == nil {
		return nil, fmt.Errorf("invalid staged parts at %d", h)
	}
	var addresses []string
	if err := json.Unmarshal(b.BlockFile["storage_contracts"], &addresses); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, addr := range append(addresses, d.Contracts...) {
		seen[addr] = true
	}
	sorted := make([]string, 0, len(seen))
	for addr := range seen {
		sorted = append(sorted, addr)
	}
	sort.Strings(sorted)
	b.BlockFile["storage_contracts"], _ = json.Marshal(sorted)
	file, err := json.Marshal(b.BlockFile)
	if err != nil {
		return nil, err
	}
	diff, _ := json.Marshal(d.Diff)
	validation, _ := json.Marshal(*b.Validation)
	return fields{"block_file": file, "header": b.Header, "state_diff": diff, "validation_hash": validation}, nil
}

func (s *stage) read(ctx context.Context, key string) ([]partial, error) {
	obj, err := s.store.GetObjectWithContext(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return nil, err
	}
	defer obj.Body.Close()
	reader, err := gzip.NewReader(obj.Body)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	var records []partial
	err = json.Unmarshal(data, &records)
	return records, err
}

func (s *stage) part(ctx context.Context, start, end int, mode string) ([]partial, error) {
	key := fmt.Sprintf("2222/v028/split-v1/%s/%d-%d.json.gz", mode, start, end)
	cached, err := s.read(ctx, key)
	if err == nil {
		return cached, nil
	}
	var ae awserr.Error
	if !errors.As(err, &ae) || ae.Code() != s3.ErrCodeNoSuchKey {
		return nil, err
	}
	segment := map[string]interface{}{"id": uuid.NewString(), "start": start, "end": end, "mode": mode}
	// Keep the writer's original JSON in MinIO, including explicit empty arrays.
	rows := make([]json.RawMessage, 0, end-start+1)
	for h := start; h <= end; h++ {
		var raw json.RawMessage
		if err := s.writer.CallContext(ctx, &raw, "trace_debankBlockSegment", hexutil.Uint64(h), segment); err != nil {
			return nil, fmt.Errorf("%s %d: %w", mode, h, err)
		}
		var result struct{ Mode string }
		if err := json.Unmarshal(raw, &result); err != nil || result.Mode != mode {
			return nil, fmt.Errorf("writer returned an invalid %s projection at %d", mode, h)
		}
		rows = append(rows, raw)
	}
	var compressed bytes.Buffer
	zip := gzip.NewWriter(&compressed)
	if err := json.NewEncoder(zip).Encode(rows); err != nil {
		return nil, err
	}
	if err := zip.Close(); err != nil {
		return nil, err
	}
	_, err = s.store.PutObjectWithContext(ctx, &s3.PutObjectInput{Bucket: &s.bucket, Key: &key, Body: bytes.NewReader(compressed.Bytes())})
	if err != nil {
		return nil, err
	}
	return s.read(ctx, key)
}

func (s *stage) block(ctx context.Context, h int) (fields, error) {
	if h < first || h > s.last {
		return nil, fmt.Errorf("outside v0.28 range %d-%d: %d", first, s.last, h)
	}
	start := first + ((h-first)/chunk)*chunk
	get := func() (interface{}, error) {
		if rows, ok := s.cache.get(start); ok {
			return rows, nil
		}
		s.slots <- struct{}{}
		defer func() { <-s.slots }()
		end := min(start+chunk-1, s.last)
		// A range may have multiple readers. Its producer outlives individual RPC cancellations.
		group, c := errgroup.WithContext(context.Background())
		var b, d []partial
		group.Go(func() error { var err error; b, err = s.part(c, start, end, blockMode); return err })
		group.Go(func() error { var err error; d, err = s.part(c, start, end, diffMode); return err })
		if err := group.Wait(); err != nil {
			return nil, err
		}
		if len(b) != end-start+1 || len(b) != len(d) {
			return nil, fmt.Errorf("incomplete range %d-%d", start, end)
		}
		rows := make([]fields, len(b))
		for i := range b {
			row, err := merge(start+i, b[i], d[i])
			if err != nil {
				return nil, err
			}
			rows[i] = row
		}
		s.cache.add(start, rows)
		return rows, nil
	}
	result := s.group.DoChan(fmt.Sprint(start), get)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case r := <-result:
		if r.Err != nil {
			log.Printf("range %d: %v", start, r.Err)
			return nil, r.Err
		}
		return r.Val.([]fields)[h-start], nil
	}
}

func (s *stage) DebankBlock(ctx context.Context, h hexutil.Uint64) (fields, error) {
	return s.block(ctx, int(h))
}

func (s *stage) DebankBlockSegment(ctx context.Context, h hexutil.Uint64, seg struct{ Start, End int }) (fields, error) {
	if int(h) < seg.Start || int(h) > seg.End {
		return nil, fmt.Errorf("invalid segment")
	}
	return s.block(ctx, int(h))
}

// The publisher checks this RPC before opening its existing S3 checkpoint.
type ethAPI struct{ writer *rpc.Client }

func (api ethAPI) ChainId(ctx context.Context) (hexutil.Uint64, error) {
	var id hexutil.Uint64
	if err := api.writer.CallContext(ctx, &id, "eth_chainId"); err != nil {
		return 0, err
	}
	if id != 2222 {
		return 0, fmt.Errorf("unexpected Kava writer chain ID %d", id)
	}
	return id, nil
}

func main() {
	listen := flag.String("listen", "127.0.0.1:39827", "merged RPC listen address")
	writer := flag.String("writer", "http://127.0.0.1:39826", "Kava replay RPC")
	endpoint := flag.String("minio", "http://127.0.0.1:39000", "local MinIO endpoint")
	bucket := flag.String("bucket", "kava-v028-stage", "dedicated staging bucket")
	last := flag.Int("last", 0, "last height to replay, at most the writer's eth_blockNumber (required)")
	flag.Parse()
	if *last < first {
		log.Fatalf("-last must be at least %d", first)
	}
	key, secret := os.Getenv("MINIO_ACCESS_KEY_ID"), os.Getenv("MINIO_SECRET_ACCESS_KEY")
	if key == "" || secret == "" {
		log.Fatal("missing MinIO credentials")
	}
	sess, err := session.NewSession(&aws.Config{Region: aws.String("us-east-1"), Endpoint: endpoint, S3ForcePathStyle: aws.Bool(true), Credentials: credentials.NewStaticCredentials(key, secret, "")})
	if err != nil {
		log.Fatal(err)
	}
	store := s3.New(sess)
	if _, err := store.HeadBucket(&s3.HeadBucketInput{Bucket: bucket}); err != nil {
		var req awserr.RequestFailure
		if !errors.As(err, &req) || req.StatusCode() != 404 {
			log.Fatal(err)
		}
		if _, err = store.CreateBucket(&s3.CreateBucketInput{Bucket: bucket}); err != nil {
			log.Fatal(err)
		}
	}
	client, err := rpc.Dial(*writer)
	if err != nil {
		log.Fatal(err)
	}
	cache, err := newRangeCache(192 << 20)
	if err != nil {
		log.Fatal(err)
	}
	server := rpc.NewServer()
	if err := server.RegisterName("trace", &stage{writer: client, store: store, bucket: *bucket, cache: cache, slots: make(chan struct{}, 24), last: *last}); err != nil {
		log.Fatal(err)
	}
	if err := server.RegisterName("eth", ethAPI{writer: client}); err != nil {
		log.Fatal(err)
	}
	log.Fatal(http.ListenAndServe(*listen, server))
}
