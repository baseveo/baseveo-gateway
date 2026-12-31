package main

import (
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestDistributionRoundsUp(t *testing.T) {
	durations := make([]uint32, 0, 200)
	for index := 200; index > 0; index-- {
		durations = append(durations, microseconds(time.Duration(index)*time.Millisecond+time.Nanosecond))
	}

	got := distributionOf(durations)

	assert.Equal(t, distribution{Count: 200, P50: 100_001, P95: 190_001, P99: 198_001, Max: 200_001}, got)
	assert.Equal(t, distribution{}, distributionOf(nil))
}

func TestThePeriodsAddUp(t *testing.T) {
	total := totals{durations: map[kind][]uint32{}, statuses: map[int]int{}}
	fast := total.add([]sending{{duration: time.Millisecond, status: 200}, {status: 503}})
	slow := total.add([]sending{{duration: 9 * time.Millisecond, status: 200}, {status: 200, wrong: true}, {status: 0}})
	result := report{Metrics: map[string]int64{}, Samples: map[string]distribution{}, Statuses: map[string]int{}}
	total.judge(options{duration: 2 * time.Second}, &result)

	assert.Equal(t, []int64{1_000, 9_000}, []int64{fast.Check.Max, slow.Check.Max})
	assert.Equal(t, []int{1, 0, 1, 1}, []int{fast.Internal, fast.Wrong, slow.Internal, slow.Wrong})
	assert.Equal(t, distribution{Count: 2, P50: 1_000, P95: 9_000, P99: 9_000, Max: 9_000}, result.Samples["check"])
	assert.Equal(t, map[string]int{"200": 3, "503": 1, "0": 1}, result.Statuses)
	assert.Equal(t, int64(400_000), result.Metrics["internal_errors_ppm"])
}

func TestABudgetIsMissedWhenItIsExceededOrNotMeasured(t *testing.T) {
	metrics := maps.Clone(limits)
	maps.Copy(metrics, minimums)
	assert.Empty(t, missed(metrics))

	metrics["wrong_answers"]++
	metrics["successful_rps"]--
	delete(metrics, "socket_ms")
	assert.Len(t, missed(metrics), 3)
}

func TestATrialForgivesTimesOnly(t *testing.T) {
	assert.False(t, wrong(map[string]int64{"p95_us": 1_000_000, "reads_per_1000_checks": 1_000}))
	for _, name := range exact {
		assert.True(t, wrong(map[string]int64{name: limits[name] + 1}), name)
	}
}

func TestOnlyTheRowsOfTheUserAreRight(t *testing.T) {
	mine, theirs := user{number: 7}, user{number: 70}
	page := func(owners ...user) []byte {
		var body []byte
		for _, owner := range owners {
			body = append(body, `{"title":"`+owner.mark()+`"}`...)
		}
		return body
	}

	assert.True(t, mine.owns(page(mine, mine, mine), 3))
	assert.False(t, mine.owns(page(mine, mine), 3), "a row is missing")
	assert.False(t, mine.owns(page(mine, mine, mine, theirs), 3), "a row of someone else")
	assert.False(t, mine.owns(page(theirs, theirs, theirs), 3))
}
