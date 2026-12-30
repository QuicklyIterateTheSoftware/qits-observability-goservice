package peers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/httpx"
)

// Node is one machine's technical id and readable name from nodes-control-goservice, of the project nodes.
type Node struct {
	ID   string `json:"id"`
	Name string `json:"target"` // the name of the machine; its "name" is a DNS label and can be null
}

// NodesControl reads the names of the machines from nodes-control-goservice.
type NodesControl struct {
	BaseURL string // its origin
	Client  *http.Client
}

// NewNodesControl asks the origin base with the bearer of tokens. Its host is
// none of the project qits, which alone get that bearer by default.
func NewNodesControl(base string, tokens httpx.TokenSource, timeout time.Duration) *NodesControl {
	t := &httpx.Transport{Tokens: tokens, AllowedHosts: []string{base}}
	return &NodesControl{BaseURL: base, Client: &http.Client{Transport: t, Timeout: timeout}}
}

// Nodes lists all nodes (id and name).
func (s *NodesControl) Nodes(ctx context.Context) ([]Node, error) {
	base := strings.TrimRight(strings.TrimSpace(s.BaseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("no address is configured for nodes-control")
	}
	target := base + "/nodes/api/nodes"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := s.httpClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("could not GET %s: %w", target, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, fmt.Errorf("could not read %s: %w", target, err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("nodes-control answered %d to GET /nodes/api/nodes: %s", resp.StatusCode, trimDetail(body))
	}
	var list []Node
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("nodes-control answered GET /nodes/api/nodes with no list of nodes: %w", err)
	}
	out := make([]Node, 0, len(list))
	for _, t := range list {
		id := strings.TrimSpace(t.ID)
		name := strings.TrimSpace(t.Name)
		if id != "" && name != "" {
			out = append(out, Node{ID: id, Name: name})
		}
	}
	return out, nil
}

func (s *NodesControl) httpClient() *http.Client {
	if s.Client != nil {
		return s.Client
	}
	return http.DefaultClient
}
