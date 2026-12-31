package main

import (
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestDistributionRoundsUp(t *testing.T) {
	durations := make([]time.Duration, 0, 200)
	for index := 200; index > 0; index-- {
		durations = append(durations, time.Duration(index)*time.Millisecond+time.Nanosecond)
	}

	got := distributionOf(durations)

	assert.Equal(t, distribution{Count: 200, P50: 100_001, P95: 190_001, P99: 198_001, Max: 200_001}, got)
	assert.Equal(t, distribution{}, distributionOf(nil))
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
