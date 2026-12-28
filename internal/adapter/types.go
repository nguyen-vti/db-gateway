package adapter

type Upstream struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	Environment string `json:"environment"`
	Address     string `json:"address"`
	Probe       string `json:"probe"`
	User        string `json:"user,omitempty"`
	Database    string `json:"database,omitempty"`
	PasswordEnv string `json:"password_env,omitempty"`
	TLS         bool   `json:"tls"`
}
