package peers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// Target is one target's technical id and readable name from qits-system-goservice.
type Target struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// SystemTargets reads target names from qits-system-goservice.
type SystemTargets struct {
	BaseURL string // ends in /system/api
	Client  *http.Client
}

// Targets lists all targets (id and name).
func (s *SystemTargets) Targets(ctx context.Context) ([]Target, error) {
	base := strings.TrimRight(strings.TrimSpace(s.BaseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("no address is configured for qits-system")
	}
	target := base + "/targets"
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
		return nil, fmt.Errorf("qits-system answered %d to GET /targets: %s", resp.StatusCode, trimDetail(body))
	}
	var list []Target
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("qits-system answered GET /targets with no target list: %w", err)
	}
	out := make([]Target, 0, len(list))
	for _, t := range list {
		id := strings.TrimSpace(t.ID)
		name := strings.TrimSpace(t.Name)
		if id != "" && name != "" {
			out = append(out, Target{ID: id, Name: name})
		}
	}
	return out, nil
}

func (s *SystemTargets) httpClient() *http.Client {
	if s.Client != nil {
		return s.Client
	}
	return http.DefaultClient
}
