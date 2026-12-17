package rsc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type SnapshotFile struct {
	AbsolutePath  string     `json:"absolutePath"`
	DisplayPath   string     `json:"displayPath"`
	Path          string     `json:"path"`
	Filename      string     `json:"filename"`
	FileMode      string     `json:"fileMode"`
	Size          *int64     `json:"size"`
	LastModified  *time.Time `json:"lastModified"`
	StatusMessage string     `json:"statusMessage"`
}

type SnapshotFilesOptions struct {
	Path           string
	First          int
	After          *string
	SearchPrefix   *string
	IsPrefixSearch *bool
}

type SnapshotFilePage struct {
	SnapshotID  string
	Path        string
	Entries     []SnapshotFile
	EndCursor   *string
	HasNextPage bool
}

func (client *Client) SnapshotFiles(ctx context.Context, snapshotID string, options SnapshotFilesOptions) (SnapshotFilePage, error) {
	return FetchSnapshotFiles(ctx, client.httpClient, client.endpoint, snapshotID, options)
}

func normalizeSnapshotFilesOptions(snapshotID string, options SnapshotFilesOptions) (SnapshotFilesOptions, error) {
	if strings.TrimSpace(snapshotID) == "" {
		return options, errors.New("RSC snapshot files require a snapshot UUID")
	}
	if options.Path == "" {
		options.Path = "/"
	}
	if options.First == 0 {
		options.First = defaultPageSize
	}
	if options.First < 1 || options.First > maxPageSize || (options.After != nil && (strings.TrimSpace(*options.After) == "" || len(*options.After) > maxCursorBytes)) {
		return options, errors.New("RSC snapshot files require a page size of 1-100 and a nonempty continuation cursor")
	}
	return options, nil
}

func decodeSnapshotFileEntries(nodes []*SnapshotFile, maxEntries int) ([]SnapshotFile, error) {
	if len(nodes) > maxEntries {
		return nil, errors.New("RSC snapshot file response exceeded the requested page size")
	}
	entries := make([]SnapshotFile, 0, len(nodes))
	seen := make(map[string]bool, len(nodes))
	for _, entry := range nodes {
		if entry == nil || entry.AbsolutePath == "" || entry.Filename == "" || entry.FileMode == "" || entry.Size == nil {
			return nil, errors.New("RSC snapshot file entry is incomplete")
		}
		if seen[entry.AbsolutePath] {
			return nil, errors.New("RSC snapshot file response contains duplicate paths")
		}
		seen[entry.AbsolutePath] = true
		entries = append(entries, *entry)
	}
	return entries, nil
}

func FetchSnapshotFiles(ctx context.Context, client *http.Client, endpoint, snapshotID string, options SnapshotFilesOptions) (SnapshotFilePage, error) {
	options, err := normalizeSnapshotFilesOptions(snapshotID, options)
	if err != nil {
		return SnapshotFilePage{}, err
	}
	if ctx == nil || client == nil {
		return SnapshotFilePage{}, errors.New("RSC snapshot files require context and HTTP client")
	}
	ctx, cancel := context.WithTimeout(ctx, maxReadDuration)
	defer cancel()
	const query = `query RSCSnapshotFiles($snapshotID: UUID!, $path: String!, $first: Int!, $after: String, $searchPrefix: String, $isPrefixSearch: Boolean) {
		browseSnapshotFileConnection(snapshotFid: $snapshotID, path: $path, first: $first, after: $after, searchPrefix: $searchPrefix, isPrefixSearch: $isPrefixSearch) {
			nodes { absolutePath displayPath path filename fileMode size lastModified statusMessage }
			pageInfo { endCursor hasNextPage }
		}
	}`
	var response struct {
		Data struct {
			Connection *struct {
				Nodes    []*SnapshotFile `json:"nodes"`
				PageInfo *struct {
					EndCursor   *string `json:"endCursor"`
					HasNextPage *bool   `json:"hasNextPage"`
				} `json:"pageInfo"`
			} `json:"browseSnapshotFileConnection"`
		} `json:"data"`
	}
	_, _, err = request(ctx, client, endpoint, query, map[string]any{
		"snapshotID": snapshotID, "path": options.Path, "first": options.First, "after": options.After,
		"searchPrefix": options.SearchPrefix, "isPrefixSearch": options.IsPrefixSearch,
	}, &response, 1)
	if err != nil {
		if errors.Is(err, errResponseTooLarge) {
			return SnapshotFilePage{}, errors.New("RSC snapshot file response exceeded 4 MiB")
		}
		return SnapshotFilePage{}, err
	}
	connection := response.Data.Connection
	if connection == nil || connection.Nodes == nil || connection.PageInfo == nil || connection.PageInfo.HasNextPage == nil {
		return SnapshotFilePage{}, errors.New("RSC snapshot file response is incomplete")
	}
	pageInfo := connection.PageInfo
	if pageInfo.EndCursor != nil && len(*pageInfo.EndCursor) > maxCursorBytes {
		return SnapshotFilePage{}, errors.New("RSC snapshot file cursor exceeded 4096 bytes")
	}
	if *pageInfo.HasNextPage && (pageInfo.EndCursor == nil || *pageInfo.EndCursor == "" || (options.After != nil && *options.After == *pageInfo.EndCursor)) {
		return SnapshotFilePage{}, errors.New("RSC snapshot file pagination did not advance")
	}
	entries, err := decodeSnapshotFileEntries(connection.Nodes, options.First)
	if err != nil {
		return SnapshotFilePage{}, err
	}
	return SnapshotFilePage{SnapshotID: snapshotID, Path: options.Path, Entries: entries, EndCursor: pageInfo.EndCursor, HasNextPage: *pageInfo.HasNextPage}, nil
}

type SnapshotManifestLimits struct {
	MaxPages   int
	MaxEntries int
}

type SnapshotManifest struct {
	SnapshotID string
	RootPath   string
	Entries    []SnapshotFile
	Pages      int
}

func (client *Client) SnapshotFileManifest(ctx context.Context, snapshotID, rootPath string, limits SnapshotManifestLimits) (SnapshotManifest, error) {
	return FetchSnapshotFileManifest(ctx, client.httpClient, client.endpoint, snapshotID, rootPath, limits)
}

type snapshotManifestBuilder struct {
	limits      SnapshotManifestLimits
	manifest    SnapshotManifest
	queue       []string
	directories map[string]bool
	seenEntries map[string]bool
}

func (b *snapshotManifestBuilder) appendPageEntries(entries []SnapshotFile) error {
	for _, entry := range entries {
		if b.seenEntries[entry.AbsolutePath] {
			return errors.New("RSC snapshot manifest encountered duplicate paths; listing is incomplete")
		}
		b.seenEntries[entry.AbsolutePath] = true
		if len(b.manifest.Entries) >= b.limits.MaxEntries {
			return errors.New("RSC snapshot manifest exceeded its entry limit; listing is incomplete")
		}
		b.manifest.Entries = append(b.manifest.Entries, entry)
		switch entry.FileMode {
		case "DIRECTORY":
			if b.directories[entry.AbsolutePath] {
				return errors.New("RSC snapshot manifest encountered a directory cycle")
			}
			b.directories[entry.AbsolutePath] = true
			b.queue = append(b.queue, entry.AbsolutePath)
		case "FILE", "SYMLINK", "SHARE":
		default:
			return fmt.Errorf("RSC snapshot manifest encountered unsupported file mode %q", entry.FileMode)
		}
	}
	return nil
}

func (b *snapshotManifestBuilder) browseDirectory(ctx context.Context, client *http.Client, endpoint, snapshotID, directory string) error {
	var after *string
	cursors := make(map[string]bool)
	for {
		if b.manifest.Pages >= b.limits.MaxPages {
			return errors.New("RSC snapshot manifest exceeded its page limit; listing is incomplete")
		}
		page, err := FetchSnapshotFiles(ctx, client, endpoint, snapshotID, SnapshotFilesOptions{Path: directory, After: after})
		if err != nil {
			return fmt.Errorf("browse RSC snapshot directory %q: %w", directory, err)
		}
		b.manifest.Pages++
		if err := b.appendPageEntries(page.Entries); err != nil {
			return err
		}
		if !page.HasNextPage {
			return nil
		}
		if cursors[*page.EndCursor] {
			return errors.New("RSC snapshot manifest encountered a cursor cycle")
		}
		cursors[*page.EndCursor] = true
		after = page.EndCursor
	}
}

func FetchSnapshotFileManifest(ctx context.Context, client *http.Client, endpoint, snapshotID, rootPath string, limits SnapshotManifestLimits) (SnapshotManifest, error) {
	if ctx == nil {
		return SnapshotManifest{}, errors.New("RSC snapshot manifest requires context")
	}
	if limits.MaxPages == 0 {
		limits.MaxPages = maxBoundedPages
	}
	if limits.MaxEntries == 0 {
		limits.MaxEntries = maxBoundedResults
	}
	if limits.MaxPages < 1 || limits.MaxPages > maxBoundedPages || limits.MaxEntries < 1 || limits.MaxEntries > maxBoundedResults {
		return SnapshotManifest{}, errors.New("RSC snapshot manifest limits must be 1-100 pages and 1-10000 entries")
	}
	if rootPath == "" {
		rootPath = "/"
	}
	ctx, cancel := context.WithTimeout(ctx, maxReadDuration)
	defer cancel()
	builder := snapshotManifestBuilder{
		limits:      limits,
		manifest:    SnapshotManifest{SnapshotID: snapshotID, RootPath: rootPath, Entries: make([]SnapshotFile, 0)},
		queue:       []string{rootPath},
		directories: map[string]bool{rootPath: true},
		seenEntries: make(map[string]bool),
	}
	for len(builder.queue) > 0 {
		directory := builder.queue[0]
		builder.queue[0] = ""
		builder.queue = builder.queue[1:]
		if err := builder.browseDirectory(ctx, client, endpoint, snapshotID, directory); err != nil {
			return SnapshotManifest{}, err
		}
	}
	return builder.manifest, nil
}
