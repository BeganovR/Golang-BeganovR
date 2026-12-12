package kafka

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
)

func TestTotalLagUsesEarliestOffsetWhenNoUsableCommit(t *testing.T) {
	starts := kadm.ListedOffsets{commandsTopic: {
		0: {Offset: 10}, 1: {Offset: 15}, 2: {Offset: 10},
	}}
	ends := kadm.ListedOffsets{commandsTopic: {
		0: {Offset: 11}, 1: {Offset: 31}, 2: {Offset: 17},
	}}
	commits := kadm.OffsetResponses{commandsTopic: {
		0: {Offset: kadm.Offset{At: 11}}, 2: {Offset: kadm.Offset{At: 9}},
	}}
	if lag, err := totalLag(commandsTopic, starts, ends, commits); lag != 23 || err != nil {
		t.Fatalf("lag = %d, error = %v, want 23, nil", lag, err)
	}
}
