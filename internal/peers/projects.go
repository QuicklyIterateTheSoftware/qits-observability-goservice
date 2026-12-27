package peers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// ProjectsIssueDoors files, comments on, and resolves work ISSUEs in qits-projects-goservice.
type ProjectsIssueDoors struct {
	BaseURL string // ends in /projects/api
	Client  *http.Client
}

// Open files a new ISSUE work item and returns its qualifiedId.
func (p *ProjectsIssueDoors) Open(ctx context.Context, projectID, title, description string) (string, error) {
	return p.OpenWithRelated(ctx, projectID, title, description, "")
}

// OpenWithRelated files a new ISSUE work item with an optional relatedTo qualifiedId.
func (p *ProjectsIssueDoors) OpenWithRelated(ctx context.Context, projectID, title, description, relatedTo string) (string, error) {
	base := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
	if base == "" {
		return "", fmt.Errorf("no address is configured for qits-projects")
	}
	payload := map[string]any{
		"archetype":   "ISSUE",
		"project":     projectID,
		"title":       title,
		"description": description,
	}
	if relatedTo != "" {
		payload["relatedTo"] = relatedTo
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	target := base + "/work"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw))
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.httpClient().Do(req)
	if err != nil {
		return "", fmt.Errorf("could not POST %s: %w", target, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusCreated {
		return "", fmt.Errorf("qits-projects answered %d to POST /work: %s", resp.StatusCode, trimDetail(body))
	}
	var out struct {
		QualifiedID string `json:"qualifiedId"`
	}
	if err := json.Unmarshal(body, &out); err != nil || strings.TrimSpace(out.QualifiedID) == "" {
		return "", fmt.Errorf("qits-projects answered POST /work without qualifiedId")
	}
	return out.QualifiedID, nil
}

// Comment posts a comment on qualifiedId; returns (false, nil) on 404.
func (p *ProjectsIssueDoors) Comment(ctx context.Context, qualifiedID, text string) (bool, error) {
	base := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
	if base == "" {
		return false, fmt.Errorf("no address is configured for qits-projects")
	}
	raw, err := json.Marshal(map[string]string{"body": text})
	if err != nil {
		return false, err
	}
	path := "/work/" + url.PathEscape(qualifiedID) + "/comments"
	target := base + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw))
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.httpClient().Do(req)
	if err != nil {
		return false, fmt.Errorf("could not POST %s: %w", target, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("qits-projects answered %d to POST %s: %s", resp.StatusCode, path, trimDetail(body))
	}
	return true, nil
}

// Resolve transitions qualifiedId to RESOLVED with reason; returns (false, nil) on 404 or 409.
func (p *ProjectsIssueDoors) Resolve(ctx context.Context, qualifiedID, reason string) (bool, error) {
	base := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
	if base == "" {
		return false, fmt.Errorf("no address is configured for qits-projects")
	}
	raw, err := json.Marshal(map[string]string{
		"target": "RESOLVED",
		"reason": reason,
	})
	if err != nil {
		return false, err
	}
	path := "/work/" + url.PathEscape(qualifiedID) + "/status"
	target := base + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw))
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.httpClient().Do(req)
	if err != nil {
		return false, fmt.Errorf("could not POST %s: %w", target, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusConflict {
		return false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("qits-projects answered %d to POST %s: %s", resp.StatusCode, path, trimDetail(body))
	}
	return true, nil
}

func (p *ProjectsIssueDoors) httpClient() *http.Client {
	if p.Client != nil {
		return p.Client
	}
	return http.DefaultClient
}

func trimDetail(b []byte) string {
	s := strings.Join(strings.Fields(string(b)), " ")
	if len(s) > 300 {
		return s[:300] + "…"
	}
	return s
}

// Project is one project, by the names people use for it, and its id.
type Project struct {
	Slug, Name, ID string
}

// Projects lists all projects.
func (p *ProjectsIssueDoors) Projects(ctx context.Context) ([]Project, error) {
	base := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("no address is configured for qits-projects")
	}
	target := base + "/projects"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := p.httpClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("could not GET %s: %w", target, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, fmt.Errorf("could not read %s: %w", target, err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("qits-projects answered %d to GET /projects: %s", resp.StatusCode, trimDetail(body))
	}
	var doc struct {
		Entries []struct {
			Project struct {
				Slug string `json:"slug"`
				Name string `json:"name"`
				ID   string `json:"id"`
			} `json:"project"`
		} `json:"entries"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("qits-projects answered GET /projects with no project list: %w", err)
	}
	out := make([]Project, 0, len(doc.Entries))
	for _, e := range doc.Entries {
		if e.Project.Slug != "" {
			out = append(out, Project(e.Project))
		}
	}
	return out, nil
}

// ProjectSlug is the slug of the project with the id, "" when there is none.
func (p *ProjectsIssueDoors) ProjectSlug(ctx context.Context, id string) (string, error) {
	base := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
	if base == "" {
		return "", fmt.Errorf("no address is configured for qits-projects")
	}
	path := "/projects/" + url.PathEscape(id)
	target := base + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := p.httpClient().Do(req)
	if err != nil {
		return "", fmt.Errorf("could not GET %s: %w", target, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", fmt.Errorf("could not read %s: %w", target, err)
	}
	if resp.StatusCode == http.StatusNotFound {
		return "", nil
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("qits-projects answered %d to GET %s: %s", resp.StatusCode, path, trimDetail(body))
	}
	var doc struct {
		Project struct {
			Slug string `json:"slug"`
		} `json:"project"`
	}
	if err := json.Unmarshal(body, &doc); err != nil || doc.Project.Slug == "" {
		return "", fmt.Errorf("qits-projects answered GET %s without a slug", path)
	}
	return doc.Project.Slug, nil
}
