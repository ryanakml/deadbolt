package artifacts

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"
)

const projectDeletionPrefix = "_deadbolt/project-deletions/v1/"

type ProjectDeletionIdentity struct {
	OrganizationID string
	ProjectID      string
}

// ArchiveProjectDeletion stores a minimal tombstone in the already configured
// artifact bucket, outside PostgreSQL's backup and restore timeline.
func (s *S3Store) ArchiveProjectDeletion(ctx context.Context, organizationID, projectID string) error {
	if !canonicalUUID(organizationID) || !canonicalUUID(projectID) {
		return fmt.Errorf("invalid deletion journal identity")
	}
	key := projectDeletionPrefix + organizationID + "/" + projectID
	resp, err := s.doSigned(ctx, http.MethodPut, key, nil, nil, hexSHA256Hex(nil))
	if err != nil {
		return fmt.Errorf("write deletion journal: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("write deletion journal: %s", resp.Status)
	}
	return nil
}

// ListProjectDeletions reads the entire prefix with continuation tokens. A
// partial or malformed listing is an error so a restore cannot omit entries.
func (s *S3Store) ListProjectDeletions(ctx context.Context) ([]ProjectDeletionIdentity, error) {
	var entries []ProjectDeletionIdentity
	query := url.Values{"list-type": {"2"}, "prefix": {projectDeletionPrefix}}
	for {
		resp, err := s.doSigned(ctx, http.MethodGet, "", query, nil, hexSHA256Hex(nil))
		if err != nil {
			return nil, fmt.Errorf("list deletion journal: %w", err)
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return nil, fmt.Errorf("list deletion journal: %s", resp.Status)
		}
		var page struct {
			XMLName   xml.Name `xml:"ListBucketResult"`
			Prefix    string   `xml:"Prefix"`
			Truncated bool     `xml:"IsTruncated"`
			Next      string   `xml:"NextContinuationToken"`
			Keys      []string `xml:"Contents>Key"`
		}
		err = xml.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&page)
		resp.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("decode deletion journal: %w", err)
		}
		if page.Prefix != projectDeletionPrefix {
			return nil, fmt.Errorf("unexpected deletion journal prefix")
		}
		for _, key := range page.Keys {
			path, ok := strings.CutPrefix(key, projectDeletionPrefix)
			orgID, projectID, separated := strings.Cut(path, "/")
			if !ok || !separated || !canonicalUUID(orgID) || !canonicalUUID(projectID) {
				return nil, fmt.Errorf("invalid deletion journal key")
			}
			entries = append(entries, ProjectDeletionIdentity{OrganizationID: orgID, ProjectID: projectID})
		}
		if !page.Truncated {
			return entries, nil
		}
		if page.Next == "" || page.Next == query.Get("continuation-token") {
			return nil, fmt.Errorf("incomplete deletion journal listing")
		}
		query.Set("continuation-token", page.Next)
	}
}

func canonicalUUID(value string) bool {
	var id pgtype.UUID
	return id.Scan(value) == nil && id.Valid && id.String() == value
}
