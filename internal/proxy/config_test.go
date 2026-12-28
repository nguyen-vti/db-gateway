package proxy

import "testing"

func TestStrictMapping(t *testing.T) {
	m := Mapping{LogicalPrefix: "app_prod_", PhysicalPrefix: "app_stg_", Overrides: map[string]string{"app_prod_custom": "legacy_special", "app_prod_deny": ""}}
	for _, x := range []struct {
		input, want string
		ok          bool
	}{
		{"app_prod_users", "app_stg_users", true}, {"app_prod_custom", "legacy_special", true}, {"other", "", false}, {"app_prod_", "", false}, {"app_prod_deny", "", false}, {"fooapp_prod_users", "", false}, {"app_prod_bad/name", "", false},
	} {
		got, e := m.Resolve(x.input)
		if (e == nil) != x.ok || got != x.want {
			t.Fatalf("%s: %q %v", x.input, got, e)
		}
	}
}
func TestVerifier(t *testing.T) {
	v, e := NewVerifier("fixture-service", "sample-password!")
	if e != nil {
		t.Fatal(e)
	}
	if len(v.Salt) < 16 || len(v.StoredKey) != 32 || len(v.ServerKey) != 32 {
		t.Fatal("invalid verifier")
	}
	if e = v.Validate(); e != nil {
		t.Fatal(e)
	}
}
