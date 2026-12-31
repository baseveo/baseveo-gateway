package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
)

const (
	// rows is how many each user has, and reads at once.
	rows = 5
	// files is how many users have one, of fileMarks marks: about 1 KiB.
	files     = 50
	fileMarks = 60
	// sessionsPerUser spreads the stored sessions, which nobody uses during the run.
	sessionsPerUser = 4
)

// schema is what the application of the users would have. The sessions are written as auth writes
// them, since signing in hashes a password: a million of them would take hours.
const schema = `
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SET ROLE baseveo_api;
CREATE TABLE public.ssr_load (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	owner uuid NOT NULL DEFAULT baseveo.user_id(),
	title text NOT NULL
);
CREATE INDEX ON public.ssr_load (owner);
ALTER TABLE public.ssr_load ENABLE ROW LEVEL SECURITY;
GRANT SELECT ON public.ssr_load TO authenticated;
GRANT SELECT, INSERT ON public.ssr_load TO service_role;
CREATE POLICY own_rows ON public.ssr_load USING (owner = (SELECT baseveo.user_id()));
CREATE POLICY own_files ON storage.objects FOR ALL TO authenticated USING (owner = (SELECT baseveo.user_id())) WITH CHECK (owner = (SELECT baseveo.user_id()));
RESET ROLE;
ALTER PUBLICATION baseveo_realtime ADD TABLE public.ssr_load;
CREATE FUNCTION pg_temp.user_of(number int) RETURNS uuid LANGUAGE sql IMMUTABLE AS $$ SELECT md5('ssr-load ' || number)::uuid $$;
CREATE TEMPORARY TABLE active (number int, hash text);
`

const storeUsers = `
INSERT INTO auth.users (id, email, email_confirmed_at, created_at, updated_at)
	SELECT pg_temp.user_of(number), 'load-' || number || '@example.com', now(), now(), now()
	FROM generate_series(0, greatest((SELECT max(number) FROM active), %[1]d / %[2]d)) AS number;
INSERT INTO public.ssr_load (owner, title)
	SELECT pg_temp.user_of(number), 'of user-' || lpad(number::text, 7, '0') || '.' FROM active, generate_series(1, %[3]d);
-- The last uses are spread over 5 minutes, as they would be after an hour of requests.
WITH session AS (
	INSERT INTO auth.sessions (id, user_id, created_at, application, last_used_at, expires_at)
		SELECT gen_random_uuid(), pg_temp.user_of(number), now() - interval '1 day', 'web', now() - random() * interval '5 minutes', now() + interval '29 days'
		FROM active
		RETURNING id, user_id, created_at
)
INSERT INTO auth.session_credentials (credential_hash, session_id, aal, authentication_methods, created_at, first_used_at)
	SELECT decode(active.hash, 'hex'), session.id, 'aal1', '[{"method": "password", "timestamp": 1767225600}]', session.created_at, session.created_at
	FROM session JOIN active ON pg_temp.user_of(active.number) = session.user_id;
WITH session AS (
	INSERT INTO auth.sessions (id, user_id, created_at, application, last_used_at, expires_at)
		SELECT gen_random_uuid(), pg_temp.user_of(number / %[2]d), now() - interval '6 days', 'web', now() - random() * interval '6 days', now() + interval '24 days'
		FROM generate_series(1, %[1]d) AS number
		RETURNING id, created_at
)
INSERT INTO auth.session_credentials (credential_hash, session_id, aal, authentication_methods, created_at, first_used_at)
	SELECT sha256(gen_random_uuid()::text::bytea), id, 'aal1', '[{"method": "password", "timestamp": 1767225600}]', created_at, created_at FROM session;
VACUUM (ANALYZE) auth.users, auth.sessions, auth.session_credentials, public.ssr_load;
CHECKPOINT;
`

func seed(ctx context.Context, target *project, chosen options, _ *report) error {
	// A user already there may be a real one.
	if count, err := target.database(ctx, "SELECT count(*) FROM auth.users"); err != nil {
		return err
	} else if count != "0" {
		return fmt.Errorf("this database has %s users: use a new, disposable installation", count)
	}

	var statements strings.Builder
	statements.WriteString(schema + "COPY active FROM stdin;\n")
	for number := range chosen.users + 2*chosen.rounds {
		secret := make([]byte, 32)
		_, _ = rand.Read(secret) // It never fails.
		owner := user{number: number, credential: "bvs_" + base64.RawURLEncoding.EncodeToString(secret)}
		hash := sha256.Sum256([]byte(owner.credential))
		fmt.Fprintf(&statements, "%d\t%s\n", number, hex.EncodeToString(hash[:]))
		target.users = append(target.users, owner)
	}
	statements.WriteString("\\.\n")
	fmt.Fprintf(&statements, storeUsers, chosen.stored, sessionsPerUser, rows)
	if _, err := target.database(ctx, statements.String()); err != nil {
		return err
	}

	if err := target.administer(ctx, "/storage/v1/bucket", map[string]string{"id": "ssr-load"}); err != nil {
		return err
	}
	for _, owner := range target.users[:files] {
		status, answer, err := target.as(ctx, owner, http.MethodPost, filePath(owner), []byte(strings.Repeat(owner.mark()+"\n", fileMarks)))
		if err != nil {
			return err
		}
		if status >= http.StatusMultipleChoices {
			return fmt.Errorf("a file was refused: %d %s", status, answer)
		}
	}
	return nil
}

func filePath(owner user) string {
	return fmt.Sprintf("/storage/v1/object/ssr-load/%d.json", owner.number)
}
