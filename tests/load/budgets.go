package main

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"time"
)

// limits and minimums are the budgets of ssr-sessions.md. p95_us, p99_us, revocation_ms and
// socket_ms are the names of the release policy, `LIMITS` in scripts/qualification.py of
// Baseveo/.github.
var (
	limits = map[string]int64{
		// The check of a session, with what the gateway and the network add to it.
		"p95_us": 10_000, "p99_us": 25_000,
		"internal_errors_ppm": 999,
		// 1 statement for each check.
		"reads_per_1000_checks": 1_000,
		// Beyond 1 for each session every 5 minutes.
		"excess_last_use_writes": 0,
		// Until the last answer given to a session after its sign-out was answered, and until its
		// socket was closed.
		"revocation_ms": 5_000, "socket_ms": 5_000,
		"accepted_after_revocation": 0,
		// Pages of rows and files that were not exactly those of their user.
		"wrong_answers": 0,
	}
	minimums = map[string]int64{"successful_rps": 1_000, "seconds": 3_600}
)

// missed lists the budgets that the metrics do not reach. A metric that is absent is missed.
func missed(metrics map[string]int64) []string {
	var missed []string
	for _, name := range slices.Sorted(maps.Keys(limits)) {
		if value, measured := metrics[name]; !measured {
			missed = append(missed, name+" was not measured")
		} else if value > limits[name] {
			missed = append(missed, fmt.Sprintf("%s is %d, more than %d", name, value, limits[name]))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(minimums)) {
		if value, measured := metrics[name]; !measured {
			missed = append(missed, name+" was not measured")
		} else if value < minimums[name] {
			missed = append(missed, fmt.Sprintf("%s is %d, less than %d", name, value, minimums[name]))
		}
	}
	return missed
}

// exact are the limits that do not depend on the machine: a trial fails too when one is exceeded.
var exact = []string{"reads_per_1000_checks", "excess_last_use_writes", "accepted_after_revocation", "wrong_answers"}

func wrong(metrics map[string]int64) bool {
	return slices.ContainsFunc(exact, func(name string) bool { return metrics[name] > limits[name] })
}

// distribution sums up the durations of one kind of request, in microseconds.
type distribution struct {
	Count int   `json:"count"`
	P50   int64 `json:"p50_us"`
	P95   int64 `json:"p95_us"`
	P99   int64 `json:"p99_us"`
	Max   int64 `json:"max_us"`
}

// microseconds rounds up, so that a result never looks better than it is. A request of over an hour
// does not exist: the client gives up long before.
func microseconds(duration time.Duration) uint32 {
	return uint32(min(math.Ceil(float64(max(0, duration))/float64(time.Microsecond)), math.MaxUint32))
}

// distributionOf sorts durations, in microseconds.
func distributionOf(durations []uint32) distribution {
	if len(durations) == 0 {
		return distribution{}
	}
	slices.Sort(durations)
	// The nearest rank, rounded up.
	at := func(share float64) int64 {
		return int64(durations[max(1, int(math.Ceil(share*float64(len(durations)))))-1])
	}
	return distribution{Count: len(durations), P50: at(.5), P95: at(.95), P99: at(.99), Max: at(1)}
}

func (distribution distribution) String() string {
	return fmt.Sprintf("p50 %.1f ms, p95 %.1f ms, p99 %.1f ms, at most %.1f ms (%d requests)", float64(distribution.P50)/1000,
		float64(distribution.P95)/1000, float64(distribution.P99)/1000, float64(distribution.Max)/1000, distribution.Count)
}

// milliseconds rounds up, as every limit is a maximum.
func milliseconds(duration time.Duration) int64 {
	return int64((duration + time.Millisecond - 1) / time.Millisecond)
}
