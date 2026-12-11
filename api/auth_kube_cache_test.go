package api

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/user"

	"github.com/longhorn/longhorn-manager/types"
)

// countingTokenReviewer answers every review with review and counts the
// reviews. When started is set, it is closed when the first review starts,
// and every review waits until release is closed.
type countingTokenReviewer struct {
	review  func(ctx context.Context, token string) (*authenticator.Response, bool, error)
	started chan struct{}
	release chan struct{}

	startOnce sync.Once
	calls     atomic.Int32
}

func (r *countingTokenReviewer) AuthenticateToken(ctx context.Context, token string) (*authenticator.Response, bool, error) {
	r.calls.Add(1)
	if r.started != nil {
		r.startOnce.Do(func() { close(r.started) })
		<-r.release
	}
	if r.review != nil {
		return r.review(ctx, token)
	}
	return &authenticator.Response{User: &user.DefaultInfo{Name: "alice"}}, true, nil
}

func TestTokenCacheKeyHoldsNoTokenAndCoversAudiences(t *testing.T) {
	const token = "a-service-account-token"
	cache := newTokenCache(nil, authReviewCacheTTL, logrus.New())

	key := cache.keyOf(token, nil)
	assert.Len(t, key, 32, "an HMAC-SHA256 sum")
	assert.NotContains(t, key, token)
	assert.Equal(t, key, cache.keyOf(token, nil), "the same input gives the same key")

	longhorn := authenticator.Audiences{types.LonghornAPIAudience}
	assert.NotEqual(t, key, cache.keyOf(token, longhorn), "the audiences are part of the key")
	assert.NotEqual(t, cache.keyOf(token, authenticator.Audiences{"ab"}), cache.keyOf(token, authenticator.Audiences{"a", "b"}),
		"audiences are not run together")
	assert.NotEqual(t, cache.keyOf("ab", authenticator.Audiences{"c"}), cache.keyOf("a", authenticator.Audiences{"bc"}),
		"the token and the audiences are not run together")

	other := newTokenCache(nil, authReviewCacheTTL, logrus.New())
	assert.NotEqual(t, key, other.keyOf(token, nil), "every cache has its own hash key")
}

func TestTokenCacheReviewsEachAudienceOnce(t *testing.T) {
	reviewer := &countingTokenReviewer{}
	cache := newTokenCache(reviewer, authReviewCacheTTL, logrus.New())
	longhorn := authenticator.WithAudiences(context.Background(), authenticator.Audiences{types.LonghornAPIAudience})

	for range 3 {
		for _, ctx := range []context.Context{longhorn, context.Background()} {
			_, ok, err := cache.AuthenticateToken(ctx, "some-token")
			require.NoError(t, err)
			assert.True(t, ok)
		}
	}
	assert.Equal(t, int32(2), reviewer.calls.Load(), "one review for each set of audiences")
}

func TestTokenCacheKeepsAnswersButNotErrors(t *testing.T) {
	testCases := []struct {
		name    string
		ok      bool
		err     error
		reviews int32
	}{
		{name: "authenticated", ok: true, reviews: 1},
		{name: "rejected without an error", ok: false, reviews: 1},
		{name: "review failed", err: errors.New("the API server is unavailable"), reviews: 3},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reviewer := &countingTokenReviewer{review: func(context.Context, string) (*authenticator.Response, bool, error) {
				if tc.ok {
					return &authenticator.Response{User: &user.DefaultInfo{Name: "alice"}}, true, nil
				}
				return nil, false, tc.err
			}}
			cache := newTokenCache(reviewer, authReviewCacheTTL, logrus.New())

			for range 3 {
				_, ok, err := cache.AuthenticateToken(context.Background(), "some-token")
				assert.Equal(t, tc.ok, ok)
				assert.Equal(t, tc.err, err)
			}
			assert.Equal(t, tc.reviews, reviewer.calls.Load())
		})
	}
}

func TestTokenCacheForgetsAnswersAfterTTL(t *testing.T) {
	reviewer := &countingTokenReviewer{}
	cache := newTokenCache(reviewer, 50*time.Millisecond, logrus.New())

	_, _, err := cache.AuthenticateToken(context.Background(), "some-token")
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond)
	_, _, err = cache.AuthenticateToken(context.Background(), "some-token")
	require.NoError(t, err)
	assert.Equal(t, int32(2), reviewer.calls.Load())
}

// joinSignal is closed when the token cache waits on the context, which it
// does only once the caller has joined a review.
type joinSignal struct {
	context.Context
	once   sync.Once
	joined chan struct{}
}

func (c *joinSignal) Done() <-chan struct{} {
	c.once.Do(func() { close(c.joined) })
	return c.Context.Done()
}

// waitFor fails the test when ch is not ready within five seconds.
func waitFor[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for "+what)
		var zero T
		return zero
	}
}

func TestTokenCacheCancelledWaiterDoesNotFailTheOthers(t *testing.T) {
	var reviewCtxErr error
	reviewer := &countingTokenReviewer{
		started: make(chan struct{}),
		release: make(chan struct{}),
		review: func(ctx context.Context, _ string) (*authenticator.Response, bool, error) {
			reviewCtxErr = ctx.Err()
			return &authenticator.Response{User: &user.DefaultInfo{Name: "alice"}}, true, nil
		},
	}
	cache := newTokenCache(reviewer, authReviewCacheTTL, logrus.New())

	type result struct {
		ok  bool
		err error
	}
	first, second := make(chan result, 1), make(chan result, 1)
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	go func() {
		_, ok, err := cache.AuthenticateToken(firstCtx, "some-token")
		first <- result{ok, err}
	}()
	waitFor(t, reviewer.started, "the review to start")
	secondCtx := &joinSignal{Context: context.Background(), joined: make(chan struct{})}
	go func() {
		_, ok, err := cache.AuthenticateToken(secondCtx, "some-token")
		second <- result{ok, err}
	}()
	waitFor(t, secondCtx.joined, "the second caller to join the review")

	cancelFirst()
	got := waitFor(t, first, "the cancelled caller")
	assert.False(t, got.ok)
	assert.ErrorIs(t, got.err, context.Canceled)

	close(reviewer.release)
	got = waitFor(t, second, "the second caller")
	assert.True(t, got.ok)
	assert.NoError(t, got.err)
	assert.NoError(t, reviewCtxErr, "the review does not end with the first caller")
	assert.Equal(t, int32(1), reviewer.calls.Load())
}

func TestTokenCacheTurnsReviewPanicIntoError(t *testing.T) {
	reviewer := &countingTokenReviewer{review: func(context.Context, string) (*authenticator.Response, bool, error) {
		panic("reviewer bug")
	}}
	logger, logs := test.NewNullLogger()
	cache := newTokenCache(reviewer, authReviewCacheTTL, logger)

	for range 2 {
		_, ok, err := cache.AuthenticateToken(context.Background(), "some-token")
		assert.False(t, ok)
		assert.ErrorContains(t, err, "reviewer bug")
	}
	assert.Equal(t, int32(2), reviewer.calls.Load(), "a panic is not cached")
	require.Len(t, logs.AllEntries(), 2)
	entry := logs.LastEntry()
	assert.Equal(t, logrus.ErrorLevel, entry.Level)
	assert.Contains(t, entry.Message, "reviewer bug")
	assert.Contains(t, entry.Message, "auth_kube_cache_test.go", "the stack of the panic")
}
