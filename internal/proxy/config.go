// Package proxy defines the common, fail-closed managed-protocol configuration.
package proxy

import (
	"crypto/rand"
	"errors"
	"regexp"
	"strings"

	"github.com/xdg-go/scram"
)

const (
	Transparent = "transparent"
	Managed     = "managed"
)

var dbName = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}$`)
var userName = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}$`)

type Mapping struct {
	LogicalPrefix  string            `json:"logical_prefix,omitempty"`
	PhysicalPrefix string            `json:"physical_prefix,omitempty"`
	Overrides      map[string]string `json:"overrides,omitempty"`
}

func (m Mapping) Validate() error {
	if (m.LogicalPrefix == "") != (m.PhysicalPrefix == "") {
		return errors.New("both mapping prefixes are required")
	}
	if m.LogicalPrefix != "" && (!dbName.MatchString(m.LogicalPrefix) || !dbName.MatchString(m.PhysicalPrefix)) {
		return errors.New("invalid mapping prefix")
	}
	if m.LogicalPrefix == "" && len(m.Overrides) == 0 {
		return errors.New("mapping requires a prefix rule or exact overrides")
	}
	for k, v := range m.Overrides {
		if !dbName.MatchString(k) || (v != "" && !dbName.MatchString(v)) {
			return errors.New("invalid database mapping override")
		}
	}
	return nil
}
func (m Mapping) Resolve(logical string) (string, error) {
	deny := errors.New("database has no configured mapping")
	if !dbName.MatchString(logical) {
		return "", deny
	}
	if target, ok := m.Overrides[logical]; ok {
		if !dbName.MatchString(target) {
			return "", deny
		}
		return target, nil
	}
	if m.LogicalPrefix != "" && m.PhysicalPrefix != "" && strings.HasPrefix(logical, m.LogicalPrefix) {
		suffix := strings.TrimPrefix(logical, m.LogicalPrefix)
		target := m.PhysicalPrefix + suffix
		if suffix != "" && dbName.MatchString(target) {
			return target, nil
		}
	}
	return "", deny
}

type ManagedConfig struct {
	GatewayUser    string             `json:"gateway_user"`
	Mappings       map[string]Mapping `json:"mappings"`
	PasswordStored bool               `json:"password_stored,omitempty"`
}

func (m *ManagedConfig) Validate(targets map[string]string) error {
	if m == nil || !userName.MatchString(m.GatewayUser) {
		return errors.New("managed route requires a valid gateway user")
	}
	if len(m.Mappings) != len(targets) {
		return errors.New("every configured environment needs an explicit mapping")
	}
	for env := range targets {
		rule, ok := m.Mappings[env]
		if !ok {
			return errors.New("missing environment database mapping")
		}
		if e := rule.Validate(); e != nil {
			return e
		}
	}
	return nil
}
func (m *ManagedConfig) Clone() *ManagedConfig {
	if m == nil {
		return nil
	}
	c := *m
	c.Mappings = make(map[string]Mapping, len(m.Mappings))
	for k, v := range m.Mappings {
		copy := v
		copy.Overrides = make(map[string]string, len(v.Overrides))
		for a, b := range v.Overrides {
			copy.Overrides[a] = b
		}
		c.Mappings[k] = copy
	}
	return &c
}

// Verifier holds only SCRAM-SHA-256 verifier material, not the service password.
type Verifier struct {
	Salt       []byte `json:"salt"`
	Iterations int    `json:"iterations"`
	StoredKey  []byte `json:"stored_key"`
	ServerKey  []byte `json:"server_key"`
}

func NewVerifier(user, password string) (Verifier, error) {
	if !userName.MatchString(user) || len(password) < 12 || len(password) > 1024 {
		return Verifier{}, errors.New("gateway password must be 12–1024 bytes")
	}
	salt := make([]byte, 24)
	if _, e := rand.Read(salt); e != nil {
		return Verifier{}, e
	}
	client, e := scram.SHA256.NewClient(user, password, "")
	if e != nil {
		return Verifier{}, errors.New("invalid gateway password")
	}
	c, e := client.GetStoredCredentialsWithError(scram.KeyFactors{Salt: string(salt), Iters: 4096})
	if e != nil {
		return Verifier{}, errors.New("could not derive SCRAM verifier")
	}
	return Verifier{Salt: salt, Iterations: c.Iters, StoredKey: c.StoredKey, ServerKey: c.ServerKey}, nil
}
func (v Verifier) Validate() error {
	if len(v.Salt) < 16 || len(v.Salt) > 64 || v.Iterations != 4096 || len(v.StoredKey) != 32 || len(v.ServerKey) != 32 {
		return errors.New("invalid SCRAM verifier")
	}
	return nil
}
func (v Verifier) Credentials() scram.StoredCredentials {
	return scram.StoredCredentials{KeyFactors: scram.KeyFactors{Salt: string(v.Salt), Iters: v.Iterations}, StoredKey: v.StoredKey, ServerKey: v.ServerKey}
}
