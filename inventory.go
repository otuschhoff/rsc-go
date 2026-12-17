package rsc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"
)

var ErrIncompleteInventory = errors.New("RSC fileset inventory is incomplete or invalid")

const (
	FilesetHostRootWindows = "WINDOWS_HOST_ROOT"
	FilesetHostRootLinux   = "LINUX_HOST_ROOT"
	FilesetHostRootNAS     = "NAS_HOST_ROOT"
	FilesetSLAUnprotected  = "UNPROTECTED"
)

type InventoryLimits struct {
	MaxPages   int
	MaxObjects int
}

type FilesetInventoryObject struct {
	ID             string
	ClusterID      string
	Root           string
	EffectiveSLAID *string
}

// CloneFilesetInventory returns a deep copy of rows, including nullable SLA IDs.
func CloneFilesetInventory(rows []FilesetInventoryObject) []FilesetInventoryObject {
	if rows == nil {
		return nil
	}
	cloned := make([]FilesetInventoryObject, len(rows))
	copy(cloned, rows)
	for index := range cloned {
		if cloned[index].EffectiveSLAID != nil {
			value := *cloned[index].EffectiveSLAID
			cloned[index].EffectiveSLAID = &value
		}
	}
	return cloned
}

type inventoryPageInfo struct {
	HasNextPage *bool   `json:"hasNextPage"`
	EndCursor   *string `json:"endCursor"`
}

type inventoryConnection[T any] struct {
	Nodes    *[]*T              `json:"nodes"`
	PageInfo *inventoryPageInfo `json:"pageInfo"`
}

type inventoryObject struct {
	ID      string `json:"id"`
	Cluster *struct {
		ID string `json:"id"`
	} `json:"cluster"`
	EffectiveSLA *struct {
		ID *string `json:"id"`
	} `json:"effectiveSlaDomain"`
}

type inventoryTemplate struct {
	ID          string                                `json:"id"`
	Descendants *inventoryConnection[inventoryObject] `json:"descendantConnection"`
}

// ValidObjectID reports whether value is a non-empty, printable RSC object or
// cluster identifier within the bounded 128-byte limit.
func ValidObjectID(value string) bool {
	return value != "" &&
		len(value) <= maxObjectIDBytes &&
		utf8.ValidString(value) &&
		!strings.ContainsFunc(value, func(character rune) bool {
			return unicode.IsSpace(character) || unicode.IsControl(character)
		})
}

func inventoryComplete[T any](connection *inventoryConnection[T], maxNodes int) bool {
	return connection != nil && connection.Nodes != nil && connection.PageInfo != nil && connection.PageInfo.HasNextPage != nil && len(*connection.Nodes) <= maxNodes
}

func (client *Client) FilesetInventory(ctx context.Context, limits InventoryLimits) ([]FilesetInventoryObject, error) {
	return FetchFilesetInventory(ctx, client.httpClient, client.endpoint, limits)
}

type filesetInventoryCollector struct {
	limits        InventoryLimits
	objects       []FilesetInventoryObject
	seenObjects   map[string]bool
	seenTemplates map[string]bool
	pages         int
}

func (c *filesetInventoryCollector) collectTemplate(root string, template *inventoryTemplate) error {
	if template == nil || !ValidObjectID(template.ID) || c.seenTemplates[template.ID] ||
		!inventoryComplete(template.Descendants, maxPageSize) || *template.Descendants.PageInfo.HasNextPage {
		return ErrIncompleteInventory
	}
	c.seenTemplates[template.ID] = true
	for _, object := range *template.Descendants.Nodes {
		if object == nil || !ValidObjectID(object.ID) || c.seenObjects[object.ID] ||
			object.Cluster == nil || !ValidObjectID(object.Cluster.ID) || len(c.objects) >= c.limits.MaxObjects {
			return ErrIncompleteInventory
		}
		c.seenObjects[object.ID] = true
		var policy *string
		if object.EffectiveSLA != nil && object.EffectiveSLA.ID != nil {
			if !ValidObjectID(*object.EffectiveSLA.ID) {
				return ErrIncompleteInventory
			}
			value := *object.EffectiveSLA.ID
			policy = &value
		}
		c.objects = append(c.objects, FilesetInventoryObject{ID: object.ID, ClusterID: object.Cluster.ID, Root: root, EffectiveSLAID: policy})
	}
	return nil
}

func (c *filesetInventoryCollector) fetchRootPage(ctx context.Context, httpClient *http.Client, endpoint, query, root string, after *string) (*inventoryConnection[inventoryTemplate], error) {
	if c.pages >= c.limits.MaxPages {
		return nil, ErrIncompleteInventory
	}
	c.pages++
	var response struct {
		Data *struct {
			Filesets *inventoryConnection[inventoryTemplate] `json:"filesetTemplates"`
		} `json:"data"`
	}
	_, _, err := request(ctx, httpClient, endpoint, query, map[string]any{"after": after}, &response, 1)
	if err != nil {
		if errors.Is(err, errResponseTooLarge) {
			return nil, ErrIncompleteInventory
		}
		return nil, err
	}
	if response.Data == nil || !inventoryComplete(response.Data.Filesets, maxPageSize) {
		return nil, ErrIncompleteInventory
	}
	for _, template := range *response.Data.Filesets.Nodes {
		if err := c.collectTemplate(root, template); err != nil {
			return nil, err
		}
	}
	return response.Data.Filesets, nil
}

func (c *filesetInventoryCollector) fetchRoot(ctx context.Context, httpClient *http.Client, endpoint, root string) error {
	const queryTemplate = `query RscFilesetInventory($after: String) { filesetTemplates(hostRoot: %s, first: 100, after: $after) { nodes { id descendantConnection(first: 100) { nodes { id cluster { id } effectiveSlaDomain { id } } pageInfo { hasNextPage } } } pageInfo { endCursor hasNextPage } } }`
	query := fmt.Sprintf(queryTemplate, root)
	var after *string
	seenCursors := make(map[string]bool)
	for {
		connection, err := c.fetchRootPage(ctx, httpClient, endpoint, query, root, after)
		if err != nil {
			return err
		}
		if !*connection.PageInfo.HasNextPage {
			return nil
		}
		value := connection.PageInfo.EndCursor
		if value == nil || strings.TrimSpace(*value) == "" || !utf8.ValidString(*value) || len(*value) > maxCursorBytes || seenCursors[*value] {
			return ErrIncompleteInventory
		}
		seenCursors[*value] = true
		cursor := *value
		after = &cursor
	}
}

func FetchFilesetInventory(ctx context.Context, httpClient *http.Client, endpoint string, limits InventoryLimits) ([]FilesetInventoryObject, error) {
	if ctx == nil || httpClient == nil || limits.MaxPages < 3 || limits.MaxPages > 30 || limits.MaxObjects < 1 || limits.MaxObjects > maxBoundedResults {
		return nil, ErrIncompleteInventory
	}
	if _, exists := ctx.Deadline(); !exists {
		return nil, ErrIncompleteInventory
	}
	collector := filesetInventoryCollector{
		limits:        limits,
		objects:       make([]FilesetInventoryObject, 0),
		seenObjects:   make(map[string]bool),
		seenTemplates: make(map[string]bool),
	}
	for _, root := range []string{FilesetHostRootWindows, FilesetHostRootLinux, FilesetHostRootNAS} {
		if err := collector.fetchRoot(ctx, httpClient, endpoint, root); err != nil {
			return nil, err
		}
	}
	return collector.objects, nil
}
