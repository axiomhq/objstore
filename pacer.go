package objstore

import (
	"context"
	"errors"
	"io"

	"golang.org/x/time/rate"
)

// paced is a Backend whose object requests each take a pacer slot first.
// The token bucket has a one-request burst: a 32-wide prefetch never exceeds
// the configured rate, and slots go out in call order so a lease renewal never
// starves behind bulk reads. Bucket management is not paced.
type paced struct {
	Backend
	limiter *rate.Limiter
}

func (p *paced) wait(ctx context.Context) error {
	if IsUrgent(ctx) {
		return nil
	}
	return p.limiter.Wait(ctx)
}

// SupportsKMS passes the wrapped backend's answer through (Store.KMS).
func (p *paced) SupportsKMS() bool {
	k, ok := p.Backend.(interface{ SupportsKMS() bool })
	return ok && k.SupportsKMS()
}

// Close passes through to the wrapped backend's Close, if any (Store.Close).
func (p *paced) Close() error {
	if c, ok := p.Backend.(interface{ Close() error }); ok {
		return c.Close()
	}
	return nil
}

func (p *paced) Put(ctx context.Context, key string, data []byte) error {
	if err := p.wait(ctx); err != nil {
		return err
	}
	return p.Backend.Put(ctx, key, data)
}

func (p *paced) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	if err := p.wait(ctx); err != nil {
		return false, err
	}
	return p.Backend.PutIfAbsent(ctx, key, data)
}

func (p *paced) Get(ctx context.Context, key string) ([]byte, error) {
	if err := p.wait(ctx); err != nil {
		return nil, err
	}
	return p.Backend.Get(ctx, key)
}

func (p *paced) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if err := p.wait(ctx); err != nil {
		return nil, err
	}
	return p.Backend.GetRange(ctx, key, offset, length)
}

func (p *paced) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if err := p.wait(ctx); err != nil {
		return nil, "", err
	}
	return p.Backend.GetWithETag(ctx, key)
}

func (p *paced) GetIfChanged(ctx context.Context, key, etag string) ([]byte, string, bool, error) {
	if err := p.wait(ctx); err != nil {
		return nil, "", false, err
	}
	return p.Backend.GetIfChanged(ctx, key, etag)
}

func (p *paced) PutIfMatch(ctx context.Context, key string, data []byte, etag string) (bool, error) {
	if err := p.wait(ctx); err != nil {
		return false, err
	}
	return p.Backend.PutIfMatch(ctx, key, data, etag)
}

func (p *paced) ListPage(ctx context.Context, prefix, after string, limit int) ([]string, string, error) {
	if err := p.wait(ctx); err != nil {
		return nil, "", err
	}
	return p.Backend.ListPage(ctx, prefix, after, limit)
}

func (p *paced) ListMetaPage(ctx context.Context, prefix, after string, limit int) ([]ObjectMeta, string, error) {
	if err := p.wait(ctx); err != nil {
		return nil, "", err
	}
	return (&Store{b: p.Backend}).ListMetaPage(ctx, prefix, after, limit)
}

func (p *paced) ListPrefixesPage(ctx context.Context, prefix, after string, limit int) ([]string, string, error) {
	if err := p.wait(ctx); err != nil {
		return nil, "", err
	}
	return p.Backend.ListPrefixesPage(ctx, prefix, after, limit)
}

// List, ListMeta and ListPrefixes wait once, though a listing can span pages.
// ponytail: pace each page if a provider's list rate limit is ever hit.
func (p *paced) List(ctx context.Context, prefix string) ([]string, error) {
	b, ok := p.Backend.(ListBackend)
	if !ok {
		return paginate(ctx, prefix, p.ListPage)
	}
	if err := p.wait(ctx); err != nil {
		return nil, err
	}
	return b.List(ctx, prefix)
}

func (p *paced) ListMeta(ctx context.Context, prefix string) ([]ObjectMeta, error) {
	if b, ok := p.Backend.(interface {
		ListMeta(context.Context, string) ([]ObjectMeta, error)
	}); ok {
		if err := p.wait(ctx); err != nil {
			return nil, err
		}
		return b.ListMeta(ctx, prefix)
	}
	if _, ok := p.Backend.(ListMetaBackend); !ok {
		return nil, OpErr("list-meta", prefix, errors.ErrUnsupported)
	}
	return paginateMeta(ctx, prefix, p.ListMetaPage)
}

func (p *paced) ListPrefixes(ctx context.Context, prefix string) ([]string, error) {
	b, ok := p.Backend.(ListBackend)
	if !ok {
		return paginate(ctx, prefix, p.ListPrefixesPage)
	}
	if err := p.wait(ctx); err != nil {
		return nil, err
	}
	return b.ListPrefixes(ctx, prefix)
}

func (p *paced) Delete(ctx context.Context, key string) error {
	if err := p.wait(ctx); err != nil {
		return err
	}
	return p.Backend.Delete(ctx, key)
}

func (p *paced) DeleteMany(ctx context.Context, keys ...string) error {
	if err := p.wait(ctx); err != nil {
		return DeleteFailures(keys, err, true)
	}
	return p.Backend.DeleteMany(ctx, keys...)
}

func (p *paced) NewReader(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := p.wait(ctx); err != nil {
		return nil, err
	}
	return (&Store{b: p.Backend}).NewReader(ctx, key, offset, length)
}

func (p *paced) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	if err := p.wait(ctx); err != nil {
		return ObjectInfo{}, err
	}
	return (&Store{b: p.Backend}).Stat(ctx, key)
}

func (p *paced) Upload(ctx context.Context, key string, body io.Reader, opts UploadOptions) (ObjectInfo, error) {
	if err := p.wait(ctx); err != nil {
		return ObjectInfo{}, err
	}
	return (&Store{b: p.Backend}).Upload(ctx, key, body, opts)
}

func (p *paced) UploadIfAbsent(ctx context.Context, key string, body io.Reader, opts UploadOptions) (ObjectInfo, bool, error) {
	if err := p.wait(ctx); err != nil {
		return ObjectInfo{}, false, err
	}
	return (&Store{b: p.Backend}).UploadIfAbsent(ctx, key, body, opts)
}

func (p *paced) UploadIfMatch(ctx context.Context, key string, body io.Reader, etag string, opts UploadOptions) (ObjectInfo, bool, error) {
	if err := p.wait(ctx); err != nil {
		return ObjectInfo{}, false, err
	}
	return (&Store{b: p.Backend}).UploadIfMatch(ctx, key, body, etag, opts)
}

func (p *paced) Sign(ctx context.Context, key string, opts SignOptions) (SignedRequest, error) {
	if err := p.wait(ctx); err != nil {
		return SignedRequest{}, err
	}
	return (&Store{b: p.Backend}).Sign(ctx, key, opts)
}
