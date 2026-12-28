package gateway

import (
	"crypto/cipher"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/gofrs/flock"
	_ "modernc.org/sqlite"
	"os"
	"path/filepath"
)

type Store struct {
	db      *sql.DB
	lock    *flock.Flock
	secrets cipher.AEAD
}

func OpenStore(path string) (*Store, error) {
	secrets, err := secretCipher()
	if err != nil {
		return nil, err
	}
	f, e := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return nil, e
	}
	f.Close()
	if e = os.Chmod(path, 0600); e != nil {
		return nil, e
	}
	canonical, e := filepath.EvalSymlinks(path)
	if e != nil {
		return nil, e
	}
	canonical, e = filepath.Abs(canonical)
	if e != nil {
		return nil, e
	}
	lock := flock.New(canonical+".lock", flock.SetPermissions(0600))
	locked, e := lock.TryLock()
	if e != nil {
		return nil, e
	}
	if !locked {
		return nil, errors.New("configuration database is already owned by another gateway process")
	}
	db, e := sql.Open("sqlite", canonical)
	if e != nil {
		lock.Close()
		return nil, e
	}
	db.SetMaxOpenConns(1)
	if _, e = db.Exec(`PRAGMA busy_timeout=5000; CREATE TABLE IF NOT EXISTS config (id INTEGER PRIMARY KEY CHECK(id=1), data TEXT NOT NULL); CREATE TABLE IF NOT EXISTS audit (id INTEGER PRIMARY KEY AUTOINCREMENT, data TEXT NOT NULL)`); e != nil {
		db.Close()
		lock.Close()
		return nil, e
	}
	return &Store{db: db, lock: lock, secrets: secrets}, nil
}
func (s *Store) close() { s.db.Close(); s.lock.Close() }
func (s *Store) load() (config, error) {
	c := config{Upstreams: map[string]Upstream{}, Routes: map[string]Route{}, UpstreamSecrets: map[string]string{}, RouteSecrets: map[string]string{}, RouteReadOnly: map[string]map[string]bool{}}
	var b string
	e := s.db.QueryRow("SELECT data FROM config WHERE id=1").Scan(&b)
	if errors.Is(e, sql.ErrNoRows) {
		return c, nil
	}
	if e != nil {
		return c, e
	}
	e = json.Unmarshal([]byte(b), &c)
	if c.Upstreams == nil || c.Routes == nil {
		return c, errors.New("invalid stored config")
	}
	if c.RouteReadOnly == nil {
		c.RouteReadOnly = map[string]map[string]bool{}
	}
	if c.RouteSecrets == nil {
		c.RouteSecrets = map[string]string{}
	}
	if c.UpstreamSecrets == nil {
		c.UpstreamSecrets = map[string]string{}
	}
	return c, e
}
func (s *Store) save(c config, a Audit) error {
	b, e := json.Marshal(c)
	if e != nil {
		return e
	}
	ev, e := json.Marshal(a)
	if e != nil {
		return e
	}
	t, e := s.db.Begin()
	if e != nil {
		return e
	}
	defer t.Rollback()
	if _, e = t.Exec("INSERT INTO config(id,data) VALUES(1,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data", string(b)); e != nil {
		return e
	}
	if _, e = t.Exec("INSERT INTO audit(data) VALUES(?)", string(ev)); e != nil {
		return e
	}
	return t.Commit()
}
func (s *Store) audit(a Audit) {
	b, _ := json.Marshal(a)
	s.db.Exec("INSERT INTO audit(data) VALUES(?)", string(b))
}
func (s *Store) events() []Audit {
	out := []Audit{}
	rows, e := s.db.Query("SELECT data FROM audit ORDER BY id DESC LIMIT 100")
	if e != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var b string
		var a Audit
		if rows.Scan(&b) == nil && json.Unmarshal([]byte(b), &a) == nil {
			out = append(out, a)
		}
	}
	return out
}
