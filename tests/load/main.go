// Command load measures the sessions of server-rendered applications on a real server, through its
// gateway, against the budgets of ssr-sessions.md in baseveo-docs. Run it from another machine than
// the server, on a disposable installation: it fills the database with a million sessions.
//
//	URL=http://10.0.0.2:8000 ANON_KEY=... SERVICE_ROLE_KEY=... APPLICATION_KEY=... go run ./tests/load \
//	  -sql "ssh root@10.0.0.2 docker exec -i baseveo-postgres-1 psql -U baseveo -d baseveo" -report report.json
//
// The names of the metrics are those of the release policy of Baseveo/.github, and others that the
// contract limits too. A missed budget, or a part that did not run, ends with status 1.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"
)

// options say how long each part lasts. The defaults are those of the contract.
type options struct {
	url, sql, watch, report            string
	stored, users, rate, rounds, burst int
	duration                           time.Duration
	trial                              bool
}

// report keeps what is needed to judge a run, and to do it again. It holds no key and no session.
type report struct {
	URL      string                  `json:"url"`
	Versions map[string]string       `json:"versions"`
	Command  []string                `json:"command"`
	Client   string                  `json:"client"`
	Started  time.Time               `json:"started"`
	Finished time.Time               `json:"finished"`
	Metrics  map[string]int64        `json:"metrics"`
	Samples  map[string]distribution `json:"samples"`
	Statuses map[string]int          `json:"statuses"`
	Periods  []periodResult          `json:"periods"`
	Database json.RawMessage         `json:"database"`
	Watched  []observation           `json:"watched,omitempty"`
	Missed   []string                `json:"missed"`
}

// observation is the output of the -watch command, such as the memory of the containers.
type observation struct {
	At     time.Time `json:"at"`
	Output string    `json:"output"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "load:", err)
		stop()
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	var chosen options
	flag.StringVar(&chosen.url, "url", os.Getenv("URL"), "address of the gateway, URL by default")
	flag.StringVar(&chosen.sql, "sql", "", "command that runs the SQL of its input as the superuser of the server's database, such as psql")
	flag.IntVar(&chosen.stored, "stored", 1_000_000, "sessions in the database")
	flag.IntVar(&chosen.users, "users", 10_000, "signed-in users who send the requests, one session each")
	flag.IntVar(&chosen.rate, "rate", 1020, "requests per second; the default is a little above the budget")
	flag.DurationVar(&chosen.duration, "duration", time.Hour, "length of the long run")
	flag.IntVar(&chosen.rounds, "rounds", 20, "sign-outs to measure, during requests and again with an open socket")
	flag.IntVar(&chosen.burst, "burst", 100, "simultaneous requests of the session that signs out")
	flag.StringVar(&chosen.watch, "watch", "", "command whose output is kept every minute of the long run, such as docker stats on the server")
	flag.BoolVar(&chosen.trial, "trial", false, "only try this tool: a missed budget that depends on the machine is named and does not fail")
	flag.StringVar(&chosen.report, "report", "", "file for the report")
	flag.Parse()
	if chosen.stored < 0 || chosen.users < files || chosen.rate < 1 || chosen.rounds < 1 || chosen.burst < 1 || chosen.duration < time.Second {
		return fmt.Errorf("every part needs at least one measure, the long run one second and %d users", files)
	}
	if chosen.sql == "" {
		return errors.New("-sql is needed, to store the sessions and to count what each check reads")
	}
	target, err := newProject(chosen, os.Getenv("ANON_KEY"), os.Getenv("SERVICE_ROLE_KEY"), os.Getenv("APPLICATION_KEY"))
	if err != nil {
		return err
	}

	result := report{
		URL: chosen.url, Command: os.Args[1:], Started: time.Now().UTC(),
		Client: fmt.Sprintf("%s/%s, %d CPUs", runtime.GOOS, runtime.GOARCH, runtime.NumCPU()),
		// Not null in the report when there is none.
		Metrics: map[string]int64{}, Samples: map[string]distribution{}, Statuses: map[string]int{}, Missed: []string{},
	}
	if result.Versions, err = target.versions(ctx); err != nil {
		return err
	}
	for _, part := range []struct {
		name string
		run  func(context.Context, *project, options, *report) error
	}{{"store the sessions", seed}, {"long run", longRun}, {"sign-outs during requests", revocations}, {"sign-outs with an open socket", sockets}} {
		fmt.Printf("%s %s\n", time.Now().Format(time.TimeOnly), part.name)
		if err := part.run(ctx, target, chosen, &result); err != nil {
			// What was measured before is worth keeping.
			err = fmt.Errorf("%s: %w", part.name, err)
			result.Finished, result.Missed = time.Now().UTC(), append(result.Missed, err.Error())
			return errors.Join(err, write(chosen.report, result))
		}
	}
	result.Finished = time.Now().UTC()
	result.Missed = append(result.Missed, missed(result.Metrics)...)

	if err := write(chosen.report, result); err != nil {
		return err
	}
	if len(result.Missed) > 0 {
		missed := fmt.Errorf("budgets not met:\n  %s", strings.Join(result.Missed, "\n  "))
		if chosen.trial && !wrong(result.Metrics) {
			fmt.Println("a trial, which proves nothing:", missed)
			return nil
		}
		return missed
	}
	fmt.Println("every budget is met")
	return nil
}

func write(path string, result report) error {
	content, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return fmt.Errorf("encode the report: %w", err)
	}
	content = append(content, '\n')
	if path == "" {
		_, err = os.Stdout.Write(content)
	} else {
		err = os.WriteFile(path, content, 0o600)
	}
	if err != nil {
		return fmt.Errorf("write the report: %w", err)
	}
	return nil
}

// shell runs a command that the operator gave.
func shell(ctx context.Context, command, input string) (string, error) {
	process := exec.CommandContext(ctx, "sh", "-c", command) // #nosec G204 G702 -- The operator's own command.
	process.Stdin = strings.NewReader(input)
	var output, problems strings.Builder
	process.Stdout, process.Stderr = &output, &problems
	if err := process.Run(); err != nil {
		return "", fmt.Errorf("%s: %w: %s", command, err, problems.String())
	}
	return strings.TrimSpace(output.String()), nil
}
