package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"
)

// socket is the least of a WebSocket client that this measure needs: short messages, and an end.
// A dependency would come with every image of the gateway, whose build collects them.
type socket struct {
	connection net.Conn
	reader     *bufio.Reader
}

func openSocket(ctx context.Context, target *project) (*socket, error) {
	connection, host, err := target.dial(ctx)
	if err != nil {
		return nil, err
	}
	key := make([]byte, 16)
	_, _ = rand.Read(key) // It never fails.
	opened := &socket{connection: connection, reader: bufio.NewReader(connection)}
	_, err = fmt.Fprintf(connection, "GET /realtime/v1/websocket?apikey=%s HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: %s\r\n\r\n", url.QueryEscape(target.anonKey), host, base64.StdEncoding.EncodeToString(key))
	if err != nil {
		return nil, errors.Join(err, connection.Close())
	}
	response, err := http.ReadResponse(opened.reader, nil)
	if err != nil {
		return nil, errors.Join(err, connection.Close())
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusSwitchingProtocols {
		return nil, errors.Join(fmt.Errorf("the socket answered %d", response.StatusCode), connection.Close())
	}
	return opened, nil
}

const (
	textFrame  = 1
	closeFrame = 8
	pingFrame  = 9
	pongFrame  = 10
)

// write sends one frame. A mask of zeros is a mask: it hides nothing, and there is nothing to hide.
func (opened *socket) write(kind byte, content []byte) error {
	header := []byte{0x80 | kind}
	switch {
	case len(content) < 126:
		header = append(header, 0x80|byte(len(content))) // #nosec G115 -- Checked above.
	case len(content) <= math.MaxUint16:
		header = binary.BigEndian.AppendUint16(append(header, 0x80|126), uint16(len(content))) // #nosec G115 -- Checked above.
	default:
		return errors.New("a message is too long")
	}
	_, err := opened.connection.Write(append(append(header, 0, 0, 0, 0), content...))
	return err //nolint:wrapcheck // It names the connection.
}

func (opened *socket) send(message map[string]any) error {
	content, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("encode a message: %w", err)
	}
	return opened.write(textFrame, content)
}

// closedError is the end that the server gave to a socket.
type closedError struct{ code uint16 }

func (closed closedError) Error() string { return fmt.Sprintf("closed with code %d", closed.code) }

// message is what this measure reads of a message.
type message struct {
	Type   string `json:"type"`
	Code   string `json:"code"`
	Record struct {
		Title string `json:"title"`
	} `json:"record"`
}

func (opened *socket) read() (message, error) {
	for {
		var header [2]byte
		if _, err := io.ReadFull(opened.reader, header[:]); err != nil {
			return message{}, err //nolint:wrapcheck // It names the connection.
		}
		length := uint64(header[1] & 127)
		if extra := map[uint64]int{126: 2, 127: 8}[length]; extra > 0 {
			var long [8]byte
			if _, err := io.ReadFull(opened.reader, long[8-extra:]); err != nil {
				return message{}, err //nolint:wrapcheck // Same.
			}
			length = binary.BigEndian.Uint64(long[:])
		}
		if length > 1<<20 {
			return message{}, errors.New("a message is too long")
		}
		content := make([]byte, length)
		if _, err := io.ReadFull(opened.reader, content); err != nil {
			return message{}, err //nolint:wrapcheck // Same.
		}
		switch header[0] & 15 {
		case textFrame:
			var read message
			if err := json.Unmarshal(content, &read); err != nil {
				return message{}, fmt.Errorf("read a message: %w", err)
			}
			return read, nil
		case pingFrame:
			if err := opened.write(pongFrame, content); err != nil {
				return message{}, err
			}
		case closeFrame:
			if len(content) < 2 {
				return message{}, closedError{}
			}
			return message{}, closedError{code: binary.BigEndian.Uint16(content)}
		}
	}
}

// expect reads until a message of this type.
func (opened *socket) expect(wanted string) error {
	for {
		read, err := opened.read()
		if err != nil {
			return fmt.Errorf("waiting for %s: %w", wanted, err)
		}
		if read.Type == "error" && read.Code != "changes_missed" {
			return fmt.Errorf("waiting for %s: %s", wanted, read.Code)
		}
		if read.Type == wanted {
			return nil
		}
	}
}

// endOfSession is the code that realtime closes a socket with when its session is over.
const endOfSession = 4001

// watched is what one socket saw around the sign-out of its user.
type watched struct {
	changes, foreign int
	// The delays count from the answer to the sign-out.
	lastChange, closed time.Duration
	err                error
}

// together is how many pages are open at once. Each one adds rows and somebody to check every row
// for, so realtime does 100 times the work for 10 times the pages: with 200 it was too far behind to
// send any row before the sign-outs.
const together = 20

// sockets signs users out while their page receives their rows live, beside the usual requests.
func sockets(ctx context.Context, target *project, chosen options, result *report) error {
	var seen []watched
	for leaving := range slices.Chunk(target.users[chosen.users+chosen.rounds:], together) {
		group := make([]watched, len(leaving))
		inserting, stop := context.WithCancel(ctx)
		var failure error
		flow(ctx, target, chosen, 10*time.Second, func() {
			var writer, pages sync.WaitGroup
			writer.Go(func() { failure = insertRows(inserting, target, leaving) })
			for index, owner := range leaving {
				pages.Go(func() { group[index] = follow(ctx, target, owner) })
			}
			pages.Wait()
			stop()
			writer.Wait()
		})
		stop()
		if err := errors.Join(ctx.Err(), failure); err != nil {
			return err
		}
		seen = append(seen, group...)
	}

	var slowest, last time.Duration
	foreign := 0
	for _, one := range seen {
		if one.err != nil {
			return one.err
		}
		if one.changes == 0 {
			return errors.New("a page received none of the rows of its user before the sign-out")
		}
		foreign += one.foreign
		slowest, last = max(slowest, one.closed), max(last, one.lastChange)
	}
	result.Metrics["wrong_answers"] += int64(foreign)
	result.Metrics["socket_ms"] = milliseconds(slowest)
	fmt.Printf("  %d sockets: the last row %d ms after the sign-out, the last one closed %d ms after it\n", len(seen), milliseconds(last), milliseconds(slowest))
	return nil
}

// insertRows adds a row for each user five times a second, so that there is always one to leak.
func insertRows(ctx context.Context, target *project, owners []user) error {
	batch := make([]map[string]string, len(owners))
	ids, err := target.database(ctx, fmt.Sprintf("SELECT json_agg(md5('ssr-load ' || number)::uuid ORDER BY number) FROM generate_series(%d, %d) AS number",
		owners[0].number, owners[len(owners)-1].number))
	if err != nil {
		return err
	}
	var identifiers []string
	if err := json.Unmarshal([]byte(ids), &identifiers); err != nil {
		return fmt.Errorf("read the users: %w", err)
	}
	for index, owner := range owners {
		batch[index] = map[string]string{"owner": identifiers[index], "title": owner.mark()}
	}
	for ctx.Err() == nil {
		if err := target.administer(ctx, "/rest/v1/ssr_load", batch); err != nil && ctx.Err() == nil {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
	return nil
}

// follow opens the page of a user, signs them out after a while and waits for the end.
func follow(ctx context.Context, target *project, owner user) watched {
	status, answer, err := target.as(ctx, owner, http.MethodPost, "/auth/v1/realtime-token", nil)
	if err != nil {
		return watched{err: err}
	}
	var token struct {
		Token string `json:"token"`
	}
	if status != http.StatusOK || json.Unmarshal(answer, &token) != nil {
		return watched{err: fmt.Errorf("the token of realtime: %d %s", status, answer)}
	}
	opened, err := openSocket(ctx, target)
	if err != nil {
		return watched{err: err}
	}
	defer func() { _ = opened.connection.Close() }()
	_ = opened.connection.SetDeadline(time.Now().Add(30 * time.Second))
	err = errors.Join(
		opened.send(map[string]any{"type": "auth", "access_token": token.Token}), opened.expect("authenticated"),
		opened.send(map[string]any{"type": "subscribe", "id": "1", "table": "ssr_load", "event": "INSERT"}), opened.expect("subscribed"))
	if err != nil {
		return watched{err: err}
	}

	// At any moment between two checks of realtime.
	type sign struct {
		at  time.Time
		err error
	}
	ended := make(chan sign, 1)
	go func() {
		time.Sleep(3*time.Second + mathrand.N(2*time.Second)) // #nosec G404 -- Not a secret.
		err := target.signOut(ctx, owner)
		ended <- sign{time.Now(), err}
	}()
	var seen watched
	var lastChange time.Time
	for {
		read, err := opened.read()
		if err != nil {
			at, out := time.Now(), <-ended
			seen.lastChange, seen.closed, seen.err = lastChange.Sub(out.at), at.Sub(out.at), out.err
			if closed, isClosed := errors.AsType[closedError](err); !isClosed || closed.code != endOfSession {
				seen.err = errors.Join(seen.err, fmt.Errorf("a socket ended otherwise than with its session: %w", err))
			}
			return seen
		}
		if read.Type == "change" {
			lastChange = time.Now()
			seen.changes++
			if read.Record.Title != owner.mark() {
				seen.foreign++
			}
		}
	}
}
