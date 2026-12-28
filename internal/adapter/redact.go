package adapter

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"
)

func hash(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(h[:12])
}
func Fingerprint(parts ...string) string { return hash(parts...) }
func alpha(c byte) bool                  { return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }
func digit(c byte) bool                  { return c >= '0' && c <= '9' }
func word(c byte) bool                   { return alpha(c) || digit(c) }
func space(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\v' || c == '\f'
}

// SQLShape preserves unquoted structural identifiers for optimization, strips quotes,
// bind values, numeric literals, comments, and all utility/unknown statement payloads.
// It is deliberately lossy and not a SQL parser or executable query.
func SQLShape(q string) (string, string) {
	if len(q) > 4096 {
		q = q[:4096]
	}
	out := []string{}
	for i := 0; i < len(q) && len(out) < 256; {
		c := q[i]
		if space(c) {
			i++
			continue
		}
		if strings.HasPrefix(q[i:], "--") || c == '#' {
			for i < len(q) && q[i] != '\n' {
				i++
			}
			continue
		}
		if strings.HasPrefix(q[i:], "/*") {
			i += 2
			depth := 1
			for i < len(q) && depth > 0 {
				if strings.HasPrefix(q[i:], "/*") {
					depth++
					i += 2
				} else if strings.HasPrefix(q[i:], "*/") {
					depth--
					i += 2
				} else {
					i++
				}
			}
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote := c
			i++
			for i < len(q) {
				if q[i] == '\\' {
					i += 2
					continue
				}
				if q[i] == quote {
					i++
					if i < len(q) && q[i] == quote {
						i++
						continue
					}
					break
				}
				i++
			}
			out = append(out, "?")
			continue
		}
		if c == '$' {
			j := i + 1
			for j < len(q) && word(q[j]) {
				j++
			}
			if j < len(q) && q[j] == '$' {
				tag := q[i : j+1]
				i = j + 1
				if n := strings.Index(q[i:], tag); n >= 0 {
					i += n + len(tag)
				} else {
					i = len(q)
				}
				out = append(out, "?")
				continue
			}
			if j > i+1 && digit(q[i+1]) {
				i = j
				out = append(out, "?")
				continue
			}
			i++
			out = append(out, "?")
			continue
		}
		if digit(c) || c == '.' && i+1 < len(q) && digit(q[i+1]) {
			j := i
			i++
			if q[j] == '0' && i < len(q) && (q[i] == 'x' || q[i] == 'X' || q[i] == 'b' || q[i] == 'B') {
				i++
				for i < len(q) && word(q[i]) {
					i++
				}
			} else {
				for i < len(q) && (digit(q[i]) || q[i] == '.' || q[i] == '_') {
					i++
				}
				if i < len(q) && (q[i] == 'e' || q[i] == 'E') {
					i++
					if i < len(q) && (q[i] == '+' || q[i] == '-') {
						i++
					}
					for i < len(q) && digit(q[i]) {
						i++
					}
				}
			}
			out = append(out, "?")
			continue
		}
		if alpha(c) {
			j := i + 1
			for j < len(q) && word(q[j]) {
				j++
			}
			w := q[i:j]
			switch strings.ToUpper(w) {
			case "TRUE", "FALSE", "NULL", "NAN", "INF", "INFINITY":
				out = append(out, "?")
			default:
				out = append(out, w)
			}
			i = j
			continue
		}
		if strings.ContainsRune("(),.;*=<>!+-/%|&:^?[]", rune(c)) {
			if c == ';' {
				break
			}
			out = append(out, string(c))
			i++
			continue
		}
		out = append(out, "?")
		for i < len(q) && !space(q[i]) && !strings.ContainsRune("(),;", rune(q[i])) {
			i++
		}
	}
	if len(out) == 0 {
		return "OTHER", "[redacted]"
	}
	op := strings.ToUpper(out[0])
	switch op {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "WITH", "EXPLAIN", "MERGE":
	default:
		if !safeOperations[op] {
			op = "OTHER"
		}
		return op, op + " [redacted]"
	}
	return op, strings.Join(out, " ")
}

var safeOperations = map[string]bool{"CREATE": true, "ALTER": true, "DROP": true, "TRUNCATE": true, "GRANT": true, "REVOKE": true, "SET": true, "SHOW": true, "BEGIN": true, "COMMIT": true, "ROLLBACK": true, "VACUUM": true, "ANALYZE": true, "COPY": true, "CALL": true, "DO": true, "PRAGMA": true, "OPTIMIZE": true, "SYSTEM": true, "USE": true}
var redisOps = map[string]bool{}

func init() {
	for _, s := range strings.Fields("GET SET MGET MSET DEL UNLINK EXISTS EXPIRE TTL PTTL PEXPIRE INCR DECR INCRBY DECRBY ADD SETEX GETSET HGET HSET HDEL HGETALL HMGET HMSET HINCRBY HSCAN LPUSH RPUSH LPOP RPOP LRANGE LLEN LTRIM BLPOP BRPOP SADD SREM SMEMBERS SISMEMBER SCARD SSCAN ZADD ZREM ZRANGE ZREVRANGE ZSCORE ZCARD ZSCAN XADD XREAD XREADGROUP XACK XLEN XRANGE SCAN KEYS SORT PUBLISH SUBSCRIBE PSUBSCRIBE AUTH HELLO CONFIG INFO PING CLIENT ACL EVAL EVALSHA FCALL SCRIPT MULTI EXEC DISCARD WATCH UNWATCH SLOWLOG FLUSHDB FLUSHALL SELECT DBSIZE SETNX GETDEL GETEX BITCOUNT BITOP PFADD PFCOUNT PFMERGE MOVE RENAME TYPE DUMP RESTORE MEMORY COMMAND MONITOR BZPOPMIN BZPOPMAX") {
		redisOps[s] = true
	}
}
func RedisShape(args []string) (string, string) {
	op := "OTHER"
	if len(args) > 0 {
		candidate := strings.ToUpper(args[0])
		if redisOps[candidate] {
			op = candidate
		}
	}
	n := len(args) - 1
	if n < 0 {
		n = 0
	}
	if n > 16 {
		n = 16
		return op, op + strings.Repeat(" ?", n) + " …"
	}
	return op, op + strings.Repeat(" ?", n)
}

var safeField = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.]{0,63}$`)

func FieldName(k string) string {
	if safeField.MatchString(k) {
		return k
	}
	switch k {
	case "$eq", "$ne", "$in", "$nin", "$gt", "$gte", "$lt", "$lte", "$and", "$or", "$not", "$exists", "$regex", "$elemMatch", "$all", "$size", "$type", "$match", "$group", "$project", "$sort", "$limit", "$lookup", "$unwind":
		return k
	}
	return "?"
}
