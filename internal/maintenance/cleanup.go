package maintenance

import (
	"blob-flow/internal/upload"
	"context"
)

type Deletion struct{ ID, Bucket, Key, Visibility string }
type Sweep struct {
	Lease, Bucket, Prefix string
	Used                  bool
}
type Store interface {
	ClaimDelete(context.Context) (Deletion, bool, error)
	DeliveryBuckets(context.Context, string, string) ([]string, error)
	FinishDelete(context.Context, string) error
	ClaimSweep(context.Context) (Sweep, bool, error)
	FinishSweep(context.Context, string) error
}
type Cleanup struct {
	Store          Store
	DeliveryBucket string
	Remove         upload.RemoveVersions
}

func (c Cleanup) Delete(ctx context.Context) (bool, error) {
	work, ok, err := c.Store.ClaimDelete(ctx)
	if err != nil || !ok {
		return false, err
	}
	if work.Key != "" {
		done, err := c.Remove(ctx, work.Bucket, work.Key, true)
		if err != nil || !done {
			return true, err
		}
	}
	buckets, err := c.Store.DeliveryBuckets(ctx, work.ID, c.DeliveryBucket)
	if err != nil {
		return true, err
	}
	for _, bucket := range buckets {
		done, err := c.Remove(ctx, bucket, work.Visibility+"/"+work.ID+"/", false)
		if err != nil || !done {
			return true, err
		}
	}
	return true, c.Store.FinishDelete(ctx, work.ID)
}

func (c Cleanup) Sweep(ctx context.Context) (bool, error) {
	work, ok, err := c.Store.ClaimSweep(ctx)
	if err != nil || !ok {
		return false, err
	}
	if !work.Used {
		done, err := c.Remove(ctx, work.Bucket, work.Prefix, false)
		if err != nil || !done {
			return true, err
		}
	}
	return true, c.Store.FinishSweep(ctx, work.Lease)
}
