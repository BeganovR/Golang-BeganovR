package push

import (
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/BeganovR/Golang-BeganovR/internal/infra/resilience"
)

func TestRetryAfterOverridesBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		policy := resilience.Policy{Attempts: 2, Initial: time.Millisecond, Max: time.Second, Multiplier: 2, Jitter: 0.2}
		wait := retryAfter(metadata.Pairs("retry-after", "3"))
		start := time.Now()
		calls := 0
		err := policy.Do(t.Context(), func() error {
			calls++
			if calls == 1 {
				return status.Error(codes.ResourceExhausted, "busy")
			}
			return nil
		}, func(err error) (bool, time.Duration) { return retryDecision(err, wait) })
		if err != nil || calls != 2 || time.Since(start) != 3*time.Second {
			t.Fatalf("calls=%d elapsed=%s err=%v", calls, time.Since(start), err)
		}
	})
}
