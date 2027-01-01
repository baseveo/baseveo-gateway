package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// kind is what a request reads. Each one has the gateway check the session.
type kind uint8

const (
	// check goes to a route of rest that reads nothing, so that its duration is that of the check
	// and of the way there and back: never better than what the contract counts.
	check kind = iota
	page
	file
)

var kindNames = [...]string{"check", "rows", "file"}

// sending is one request of the long run. There are millions: it stays small.
type sending struct {
	duration, late time.Duration
	status         int16
	kind           kind
	wrong          bool
}

// read sends one request of a user, and says whether the answer is wrong: accepted, but not what
// is theirs.
func (target *project) read(ctx context.Context, owner user, asked kind) (status int, wrong bool) {
	path, marks := "/rest/v1/healthz", 0
	switch asked {
	case page:
		path, marks = "/rest/v1/ssr_load?select=title&order=id&limit=100", rows
	case file:
		path, marks = filePath(owner), fileMarks
	}
	status, body, err := target.as(ctx, owner, http.MethodGet, path, nil)
	if err != nil {
		return 0, false
	}
	return status, status == http.StatusOK && !owner.owns(body, marks)
}

// flow sends requests at a steady rate, whether or not the previous ones were answered: a slow
// server gets no rest. Of 20, 17 read rows, 2 only check the session and 1 reads a file. meanwhile,
// if any, runs beside it.
func flow(ctx context.Context, target *project, chosen options, duration time.Duration, meanwhile func()) []sending {
	sent := make([]sending, int(duration.Seconds()*float64(chosen.rate)))
	var group sync.WaitGroup
	if meanwhile != nil {
		group.Go(meanwhile)
	}
	begun := time.Now()
	for index := range sent {
		at := begun.Add(time.Duration(index) * time.Second / time.Duration(chosen.rate))
		time.Sleep(time.Until(at))
		if ctx.Err() != nil {
			break
		}
		group.Go(func() {
			// A step prime with the number of users goes through all of them in no obvious order.
			owner, asked := target.users[index*7919%chosen.users], page
			switch index % 20 {
			case 0, 10:
				asked = check
			case 5:
				owner, asked = target.users[index/20%files], file
			}
			started := time.Now()
			status, wrong := target.read(ctx, owner, asked)
			sent[index] = sending{duration: time.Since(started), late: started.Sub(at), status: int16(status), kind: asked, wrong: wrong} // #nosec G115 -- An HTTP status.
		})
	}
	group.Wait()
	return sent
}

// sampleActivity looks at the connections twice a second, for as long as the run: a new connection
// for each look would weigh on what is measured. It commits each look: a transaction as long as the
// run keeps PostgreSQL from deleting any WAL since its start, 11 MB a minute here, and dead rows.
const sampleActivity = `
CREATE TEMPORARY TABLE samples (connections int, active int, waiting int, for_auth int);
DO $$
DECLARE until timestamptz := clock_timestamp() + interval '%d seconds';
BEGIN
	WHILE clock_timestamp() < until LOOP
		PERFORM pg_stat_clear_snapshot();
		INSERT INTO samples SELECT count(*), count(*) FILTER (WHERE state = 'active'),
			count(*) FILTER (WHERE wait_event_type = 'Lock'), count(*) FILTER (WHERE usename = 'baseveo_auth')
			FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid();
		COMMIT;
		PERFORM pg_sleep(0.5);
	END LOOP;
END $$;
SELECT json_build_object('samples', count(*), 'connections_most', max(connections), 'connections_allowed', current_setting('max_connections')::int,
	'active_most', max(active), 'waiting_for_a_lock_most', max(waiting), 'samples_waiting_for_a_lock', count(*) FILTER (WHERE waiting > 0),
	'connections_of_auth_most', max(for_auth)) FROM samples;`

// readStatements counts what auth ran since the reset. Its last uses are the only writes of a check.
const readStatements = `
WITH auth AS (
	SELECT query, calls, rows, mean_exec_time, max_exec_time, query ~ 'last_used_at = ' AS writes_use
	FROM pg_stat_statements WHERE userid = 'baseveo_auth'::regrole AND query ~* '^\s*(SELECT|UPDATE|INSERT|DELETE|WITH)'
)
SELECT json_build_object('reads', coalesce(sum(calls) FILTER (WHERE NOT writes_use), 0),
	'last_use_writes', coalesce(sum(rows) FILTER (WHERE writes_use), 0),
	'read_mean_us', round((sum(mean_exec_time * calls) FILTER (WHERE NOT writes_use) / nullif(sum(calls) FILTER (WHERE NOT writes_use), 0) * 1000)::numeric),
	'read_max_us', round((max(max_exec_time) FILTER (WHERE NOT writes_use) * 1000)::numeric),
	'sessions', (SELECT count(*) FROM auth.sessions)) FROM auth;`

func longRun(ctx context.Context, target *project, chosen options, result *report) error {
	// Connections and caches settle first.
	flow(ctx, target, chosen, min(10*time.Second, chosen.duration), nil)
	if _, err := target.database(ctx, "SELECT pg_stat_statements_reset()"); err != nil {
		return err
	}

	watching, stop := context.WithCancel(ctx)
	defer stop()
	var beside sync.WaitGroup
	if chosen.watch != "" {
		beside.Go(func() { result.Watched = watch(watching, chosen.watch) })
	}
	var activity string
	var failure error
	beside.Go(func() {
		activity, failure = target.database(ctx, fmt.Sprintf(sampleActivity, int(chosen.duration.Seconds())))
	})
	total := totals{durations: map[kind][]uint32{}, statuses: map[int]int{}}
	for left := chosen.duration; left > 0 && ctx.Err() == nil; left -= period {
		lasting := min(period, left)
		begun := time.Now().UTC()
		part := total.add(flow(ctx, target, chosen, lasting, nil))
		part.At, part.Seconds = begun, int(lasting.Seconds())
		result.Periods = append(result.Periods, part)
		fmt.Printf("  %s %s\n", begun.Format(time.TimeOnly), part)
	}
	stop()
	beside.Wait()
	if err := errors.Join(ctx.Err(), failure); err != nil {
		return err
	}
	counted, err := target.database(ctx, readStatements)
	if err != nil {
		return err
	}
	var statements struct {
		Reads         int64 `json:"reads"`
		LastUseWrites int64 `json:"last_use_writes"`
	}
	if err := json.Unmarshal([]byte(counted), &statements); err != nil {
		return fmt.Errorf("read what the database counted: %w", err)
	}
	result.Database = json.RawMessage(`{"activity":` + activity + `,"auth":` + counted + `}`)

	total.judge(chosen, result)
	checks := int64(total.count)
	result.Metrics["reads_per_1000_checks"] = (statements.Reads*1_000 + checks/2) / checks
	perSession := int64(chosen.duration/(5*time.Minute)) + 1
	result.Metrics["excess_last_use_writes"] = max(0, statements.LastUseWrites-perSession*int64(chosen.users))
	fmt.Printf("  the database: %s\n", result.Database)
	return nil
}

// period separates the long run into parts: what a leak does shows from one to the next, and a day
// of requests is never held whole. The requests of one are all answered before the next begins.
const period = 10 * time.Minute

// totals adds up the requests of the long run. Durations are in microseconds.
type totals struct {
	count, succeeded, internal, wrong int
	durations                         map[kind][]uint32
	late                              []uint32
	statuses                          map[int]int
}

// periodResult is what one part of the long run gave.
type periodResult struct {
	At       time.Time    `json:"at"`
	Seconds  int          `json:"seconds"`
	Requests int          `json:"requests"`
	Internal int          `json:"internal_errors"`
	Wrong    int          `json:"wrong_answers"`
	Check    distribution `json:"check"`
	Rows     distribution `json:"rows"`
}

func (part periodResult) String() string {
	return fmt.Sprintf("%d requests, %d internal errors, %d wrong answers; check: %s; rows: %s",
		part.Requests, part.Internal, part.Wrong, part.Check, part.Rows)
}

func (total *totals) add(sent []sending) periodResult {
	first := map[kind]int{check: len(total.durations[check]), page: len(total.durations[page])}
	internal, wrong := total.internal, total.wrong
	for _, one := range sent {
		total.late = append(total.late, microseconds(one.late))
		total.statuses[int(one.status)]++
		switch {
		case one.wrong:
			total.wrong++
		case one.status == http.StatusOK:
			total.succeeded++
			total.durations[one.kind] = append(total.durations[one.kind], microseconds(one.duration))
		case one.status == 0 || one.status >= http.StatusInternalServerError:
			total.internal++
		}
	}
	total.count += len(sent)
	// Copies: the order of all the durations is not that of one period.
	of := func(asked kind) distribution {
		return distributionOf(slices.Clone(total.durations[asked][first[asked]:]))
	}
	return periodResult{Requests: len(sent), Internal: total.internal - internal, Wrong: total.wrong - wrong, Check: of(check), Rows: of(page)}
}

// judge turns the requests of the long run into metrics.
func (total *totals) judge(chosen options, result *report) {
	for asked, measured := range total.durations {
		result.Samples[kindNames[asked]] = distributionOf(measured)
		fmt.Printf("  %s: %s\n", kindNames[asked], result.Samples[kindNames[asked]])
	}
	// How late this tool sent the requests: when it is not far below the budgets, the client is
	// too small for the rate, and the run judges nothing.
	result.Samples["client_late"] = distributionOf(total.late)
	for status, count := range total.statuses {
		result.Statuses[strconv.Itoa(status)] = count
	}
	seconds := int64(chosen.duration.Seconds())
	result.Metrics["p95_us"], result.Metrics["p99_us"] = result.Samples["check"].P95, result.Samples["check"].P99
	result.Metrics["seconds"] = seconds
	result.Metrics["successful_rps"] = int64(total.succeeded) / seconds
	// Rounded up: one error in a short run is not none.
	result.Metrics["internal_errors_ppm"] = (int64(total.internal)*1_000_000 + int64(total.count) - 1) / int64(total.count)
	result.Metrics["wrong_answers"] = int64(total.wrong)
	fmt.Printf("  %d requests by status (0: no answer): %v; sent late: %s\n", total.count, result.Statuses, result.Samples["client_late"])
}

// watch keeps the output of a command, now and then every minute.
func watch(ctx context.Context, command string) []observation {
	var kept []observation
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		output, err := shell(ctx, command, "")
		if ctx.Err() != nil {
			return kept
		}
		if err != nil {
			output = err.Error()
		}
		kept = append(kept, observation{At: time.Now().UTC(), Output: output})
		if len(kept)%int(period/time.Minute) == 1 {
			fmt.Printf("  %s\n", strings.ReplaceAll(strings.TrimSpace(output), "\n", "; "))
		}
		select {
		case <-ctx.Done():
			return kept
		case <-ticker.C:
		}
	}
}

// revocations signs users out while many requests use their session, beside the usual ones. No
// request sent after the answer to the sign-out may be accepted.
func revocations(ctx context.Context, target *project, chosen options, result *report) error {
	const before, after = 300 * time.Millisecond, 700 * time.Millisecond
	leaving := target.users[chosen.users : chosen.users+chosen.rounds]
	var slowest time.Duration
	var accepted, unexpected, wrong int
	var failure error
	flow(ctx, target, chosen, time.Duration(chosen.rounds)*(before+after), func() {
		for _, owner := range leaving {
			type attempt struct {
				sent, answered time.Time
				status         int
				wrong          bool
			}
			attempts := make([][]attempt, chosen.burst)
			using, stop := context.WithCancel(ctx)
			var group sync.WaitGroup
			for index := range attempts {
				group.Go(func() {
					for using.Err() == nil {
						one := attempt{sent: time.Now()}
						one.status, one.wrong = target.read(ctx, owner, kind(index%2)) // #nosec G115 -- check or page.
						one.answered = time.Now()
						attempts[index] = append(attempts[index], one)
						// Below the limit of one visitor with every round.
						time.Sleep(200 * time.Millisecond)
					}
				})
			}
			time.Sleep(before)
			leftAt := time.Now()
			failure = errors.Join(failure, target.signOut(ctx, owner))
			ended := time.Now()
			time.Sleep(after)
			stop()
			group.Wait()
			for _, one := range slicesOf(attempts) {
				switch {
				case one.status == http.StatusOK:
					slowest = max(slowest, one.answered.Sub(ended))
					if one.sent.After(ended) {
						accepted++
					}
					if one.wrong {
						wrong++
					}
				case one.status != http.StatusUnauthorized, one.answered.Before(leftAt):
					unexpected++
				}
			}
		}
	})
	if err := errors.Join(ctx.Err(), failure); err != nil {
		return err
	}
	result.Metrics["accepted_after_revocation"] = int64(accepted)
	result.Metrics["revocation_ms"] = milliseconds(slowest)
	result.Metrics["wrong_answers"] += int64(wrong)
	fmt.Printf("  %d sign-outs during %d requests at once: %d accepted afterwards, the last answer %d ms after the sign-out\n",
		chosen.rounds, chosen.burst, accepted, milliseconds(slowest))
	if unexpected > 0 {
		result.Missed = append(result.Missed, fmt.Sprintf("%d requests got neither their rows nor a refusal during the sign-outs", unexpected))
	}
	return nil
}

func slicesOf[T any](groups [][]T) []T {
	var all []T
	for _, group := range groups {
		all = append(all, group...)
	}
	return all
}
