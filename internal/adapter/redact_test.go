package adapter

import (
	"strings"
	"testing"
)

func TestSQLShapeRedactsValuesCommentsAndQuotedIdentifiers(t *testing.T) {
	q := `SELECT customer_id, "private_owner" FROM orders WHERE email='foo@example.test' AND account=123456 AND memo=$x$private note$x$ /* comment with credential secret123 */ -- line secret789`
	op, s := SQLShape(q)
	if op != "SELECT" || !strings.Contains(s, "orders") || !strings.Contains(s, "customer_id") {
		t.Fatalf("lost query structure %s %s", op, s)
	}
	for _, secret := range []string{"private_owner", "foo@example.test", "123456", "private note", "secret123", "secret789"} {
		if strings.Contains(s, secret) {
			t.Fatalf("leaked %q in %s", secret, s)
		}
	}
}
func TestSQLShapeFailsClosedForUtilityAndUnterminated(t *testing.T) {
	_, s := SQLShape("CREATE USER alice PASSWORD 'token'")
	if strings.Contains(s, "alice") || strings.Contains(s, "token") {
		t.Fatal(s)
	}
	_, s = SQLShape("SELECT * FROM orders WHERE note='unterminated-secret")
	if strings.Contains(s, "unterminated-secret") {
		t.Fatal(s)
	}
	_, s = SQLShape("SELECT '\\'secret' FROM x")
	if strings.Contains(s, "secret") {
		t.Fatal(s)
	}
}
func TestRedisShapeNeverIncludesArgumentsOrUnknownCommand(t *testing.T) {
	op, s := RedisShape([]string{"AUTH", "root", "password"})
	if op != "AUTH" || s != "AUTH ? ?" {
		t.Fatal(op, s)
	}
	op, s = RedisShape([]string{"my-password-is-private", "foo"})
	if op != "OTHER" || strings.Contains(s, "private") {
		t.Fatal(op, s)
	}
}
