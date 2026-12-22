package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
)

const schema = `CREATE TABLE IF NOT EXISTS raftify_jobs (
 id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 idem BINARY(32) NOT NULL UNIQUE,
 version VARCHAR(63) NOT NULL,
 payload MEDIUMBLOB NOT NULL,
 submitted BOOLEAN NOT NULL DEFAULT FALSE,
 receipt VARCHAR(16) NOT NULL DEFAULT '',
 last_token BIGINT NOT NULL DEFAULT 0,
 created TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6),
 INDEX pending(submitted,created)
) ENGINE=InnoDB`

type message struct {
	Email string `json:"email"`
	Text  string `json:"plainText"`
}
type vault struct {
	group, current string
	keys           map[string][]byte
}
type row struct {
	id, version   string
	idem, payload []byte
}

var invalid = errors.New("invalid encrypted job")
var conflict = errors.New("idempotency conflict")

func loadKeys(group, current, path string) (vault, error) {
	v := vault{group, current, map[string][]byte{}}
	data, e := os.ReadFile(path)
	if e != nil {
		return v, e
	}
	values := map[string]string{}
	if json.Unmarshal(data, &values) != nil {
		return v, invalid
	}
	for id, value := range values {
		key, e := hex.DecodeString(value)
		if !name.MatchString(id) || e != nil || len(key) != 32 {
			return v, invalid
		}
		v.keys[id] = key
	}
	if v.keys[current] == nil {
		return v, invalid
	}
	return v, nil
}

func randomID() string { var b [16]byte; rand.Read(b[:]); return hex.EncodeToString(b[:]) }
func (v vault) aead(r row) (cipher.AEAD, []byte, error) {
	if len(r.payload) < 32 || v.keys[r.version] == nil {
		return nil, nil, invalid
	}
	aad := []byte(strings.Join([]string{"raftify-v1", v.group, r.version, r.id, hex.EncodeToString(r.idem)}, "/"))
	key, e := hkdf.Key(sha256.New, v.keys[r.version], r.payload[:32], string(aad), 16)
	if e != nil {
		return nil, nil, invalid
	}
	block, e := aes.NewCipher(key)
	if e != nil {
		return nil, nil, invalid
	}
	a, e := cipher.NewGCMWithRandomNonce(block)
	return a, aad, e
}
func (v vault) seal(idem []byte, msg message) (row, error) {
	r := row{randomID(), v.current, idem, make([]byte, 32)}
	rand.Read(r.payload)
	a, aad, e := v.aead(r)
	if e != nil {
		return row{}, e
	}
	data, e := json.Marshal(msg)
	if e != nil {
		return row{}, e
	}
	r.payload = a.Seal(r.payload, nil, data, aad)
	return r, nil
}
func (v vault) open(r row) (message, error) {
	var m message
	a, aad, e := v.aead(r)
	if e != nil {
		return m, invalid
	}
	data, e := a.Open(nil, nil, r.payload[32:], aad)
	if e != nil || json.Unmarshal(data, &m) != nil {
		return message{}, invalid
	}
	return m, nil
}

// Autocommit the immutable envelope before contacting any voter. A retry
// authenticates and compares the original row, including both recipient and body.
func (v vault) accept(ctx context.Context, db *sql.DB, key string, m message) (string, error) {
	digest := sha256.Sum256([]byte(key))
	r, e := v.seal(digest[:], m)
	if e != nil {
		return "", e
	}
	_, e = db.ExecContext(ctx, "INSERT INTO raftify_jobs(id,idem,version,payload) VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE id=id", r.id, r.idem, r.version, r.payload)
	if e != nil {
		return "", e
	}
	e = db.QueryRowContext(ctx, "SELECT id,idem,version,payload FROM raftify_jobs WHERE idem=?", digest[:]).Scan(&r.id, &r.idem, &r.version, &r.payload)
	if e != nil || !bytes.Equal(r.idem, digest[:]) {
		return "", invalid
	}
	saved, e := v.open(r)
	if e != nil {
		return "", e
	}
	if saved != m {
		return "", conflict
	}
	return r.id, nil
}
