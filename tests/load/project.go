package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// project is the server under test, seen by the server of one application.
type project struct {
	url, anonKey, serviceKey, applicationKey, sql string
	client                                        *http.Client
	// The users of the long run, then those who sign out.
	users []user
}

// user has one session, whose cookie would hold credential.
type user struct {
	number     int
	credential string
}

// mark is in every row and file of the user, and in nothing of anyone else.
func (owner user) mark() string { return fmt.Sprintf("of user-%07d.", owner.number) }

// owns reports whether body holds the mark of the user count times, and no other mark.
func (owner user) owns(body []byte, count int) bool {
	return bytes.Count(body, []byte("of user-")) == count && bytes.Count(body, []byte(owner.mark())) == count
}

// address is the one the application names for the user, so that each has their own limits.
func (owner user) address() string {
	return fmt.Sprintf("10.%d.%d.%d", owner.number>>16&255, owner.number>>8&255, owner.number&255)
}

func newProject(chosen options, anonKey, serviceKey, applicationKey string) (*project, error) {
	if chosen.url == "" || anonKey == "" || serviceKey == "" || applicationKey == "" {
		return nil, errors.New("set URL, ANON_KEY, SERVICE_ROLE_KEY and APPLICATION_KEY to those of the server")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns, transport.MaxIdleConnsPerHost = 0, 2_000
	return &project{
		url: strings.TrimSuffix(chosen.url, "/"), anonKey: anonKey, serviceKey: serviceKey, applicationKey: applicationKey, sql: chosen.sql,
		client: &http.Client{Transport: transport, Timeout: 30 * time.Second},
	}, nil
}

func (target *project) database(ctx context.Context, statements string) (string, error) {
	return shell(ctx, target.sql+" -XAtq -v ON_ERROR_STOP=1", statements)
}

// send reads the answer to its last byte: the durations include all of it. No status is a
// connection that failed.
func (target *project) send(ctx context.Context, method, path string, body any, headers map[string]string) (int, []byte, error) {
	var content io.Reader
	switch given := body.(type) {
	case nil:
	case []byte:
		content = bytes.NewReader(given)
	default:
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, fmt.Errorf("encode the body: %w", err)
		}
		content = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, target.url+path, content) // #nosec G704 -- The operator chooses the server.
	if err != nil {
		return 0, nil, fmt.Errorf("prepare %s: %w", path, err)
	}
	if content != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	request.Header.Set("apikey", target.anonKey)
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := target.client.Do(request) // #nosec G704 -- Same.
	if err != nil {
		return 0, nil, err //nolint:wrapcheck // It names the method and the address.
	}
	defer func() { _ = response.Body.Close() }()
	read, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, nil, fmt.Errorf("read the answer of %s: %w", path, err)
	}
	return response.StatusCode, read, nil
}

// as sends a request of the application for one of its users.
func (target *project) as(ctx context.Context, owner user, method, path string, body any) (int, []byte, error) {
	return target.send(ctx, method, path, body, map[string]string{
		"Baseveo-Application-Key": target.applicationKey, "Baseveo-Client-IP": owner.address(), "Authorization": "Bearer " + owner.credential,
	})
}

// administer sends a request with the service_role key, whose failure ends the run.
func (target *project) administer(ctx context.Context, path string, body any) error {
	status, answer, err := target.send(ctx, http.MethodPost, path, body, map[string]string{"apikey": target.serviceKey})
	if err == nil && status >= http.StatusMultipleChoices {
		err = fmt.Errorf("%s answered %d %s", path, status, answer)
	}
	return err
}

func (target *project) signOut(ctx context.Context, owner user) error {
	status, answer, err := target.as(ctx, owner, http.MethodPost, "/auth/v1/logout", nil)
	if err == nil && status != http.StatusNoContent {
		err = fmt.Errorf("a sign-out answered %d %s", status, answer)
	}
	return err
}

func (target *project) versions(ctx context.Context) (map[string]string, error) {
	versions := map[string]string{}
	for name, path := range map[string]string{
		"gateway": "/healthz", "auth": "/auth/v1/healthz", "rest": "/rest/v1/healthz", "storage": "/storage/v1/healthz", "realtime": "/realtime/v1/healthz",
	} {
		status, answer, err := target.send(ctx, http.MethodGet, path, nil, nil)
		if err != nil {
			return nil, err
		}
		var health struct {
			Version string `json:"version"`
		}
		if status != http.StatusOK || json.Unmarshal(answer, &health) != nil {
			return nil, fmt.Errorf("%s answered %d %s", path, status, answer)
		}
		versions[name] = health.Version
	}
	return versions, nil
}

// dial connects to the host of the gateway, as its address says.
func (target *project) dial(ctx context.Context) (net.Conn, string, error) {
	address, err := url.Parse(target.url)
	if err != nil {
		return nil, "", fmt.Errorf("read the address: %w", err)
	}
	host, secure := address.Host, address.Scheme == "https"
	if address.Port() == "" {
		host = net.JoinHostPort(address.Hostname(), map[bool]string{true: "443", false: "80"}[secure])
	}
	var connection net.Conn
	if secure {
		connection, err = (&tls.Dialer{}).DialContext(ctx, "tcp", host)
	} else {
		connection, err = (&net.Dialer{}).DialContext(ctx, "tcp", host)
	}
	if err != nil {
		return nil, "", fmt.Errorf("connect to the gateway: %w", err)
	}
	return connection, address.Host, nil
}
