package rsc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type NodeStatsOptions struct {
	Start           time.Time
	End             time.Time
	Aggregation     string
	NodeID          string
	IncludeExtended bool
	MaxPages        int
	MaxSamples      int
}

var ErrIncompleteNodeStats = errors.New("RSC node statistics are incomplete or exceed read bounds")

type NodeStats struct {
	ClusterID                     string `json:"clusterId"`
	NodeID                        string `json:"nodeId"`
	Time                          string `json:"time"`
	CPUStat                       *int64 `json:"cpuStat"`
	UsedMemoryPercent             *int   `json:"usedMemoryStat"`
	IOPSReadsPerSecond            *int64 `json:"iopsReadsPerSecond"`
	IOPSWritesPerSecond           *int64 `json:"iopsWritesPerSecond"`
	ReadThroughputBytesPerSecond  *int64 `json:"readThroughputBytesPerSecond"`
	WriteThroughputBytesPerSecond *int64 `json:"writeThroughputBytesPerSecond"`
	DiskUtilBasisPoints           *int64 `json:"diskUtilBasisPoints"`
	LoadAvg5MinMilli              *int64 `json:"loadAvg5MinMilli"`
}

// Timestamp parses the sample's RFC3339Nano observation timestamp in UTC.
func (sample NodeStats) Timestamp() (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, sample.Time)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse RSC node stats timestamp: %w", err)
	}
	return parsed.UTC(), nil
}

type ClusterNodeStatsInfo struct {
	ClusterID   string
	ClusterName string
	Samples     []NodeStats
}

func (client *Client) NodeStats(ctx context.Context, filter string, options NodeStatsOptions) ([]ClusterNodeStatsInfo, error) {
	return FetchNodeStatsForCluster(ctx, client.httpClient, client.endpoint, filter, options)
}

func FetchNodeStatsForCluster(ctx context.Context, client *http.Client, endpoint, clusterName string, options NodeStatsOptions) ([]ClusterNodeStatsInfo, error) {
	if ctx == nil || client == nil {
		return nil, ErrIncompleteNodeStats
	}
	if options.MaxPages == 0 {
		options.MaxPages = 10
	}
	if options.MaxSamples == 0 {
		options.MaxSamples = maxBoundedResults
	}
	if options.MaxPages < 1 || options.MaxPages > 10 || options.MaxSamples < 1 || options.MaxSamples > maxBoundedResults {
		return nil, ErrIncompleteNodeStats
	}
	ctx, cancel := context.WithTimeout(ctx, maxReadDuration)
	defer cancel()
	if options.Start.IsZero() != options.End.IsZero() || (!options.Start.IsZero() && !options.Start.Before(options.End)) {
		return nil, errors.New("RSC node statistics require both start and end, with start before end")
	}
	switch options.Aggregation {
	case "", "AVERAGE", "MAX", "UNDEFINED":
	default:
		return nil, fmt.Errorf("invalid RSC node statistics aggregation %q", options.Aggregation)
	}
	variables := map[string]any{"after": nil, "timeRange": nil, "aggregation": nil, "nodeID": nil}
	filterVarDecl := ""
	filterArg := ""
	if cluster := strings.TrimSpace(clusterName); cluster != "" && cluster != "%" {
		filterVarDecl = ", $clusterName: String"
		filterArg = "filter: {name: $clusterName}, "
		variables["clusterName"] = cluster
	}
	if !options.Start.IsZero() {
		variables["timeRange"] = map[string]string{
			"start": options.Start.UTC().Format(time.RFC3339Nano),
			"end":   options.End.UTC().Format(time.RFC3339Nano),
		}
	}
	if options.Aggregation != "" {
		variables["aggregation"] = options.Aggregation
	}
	if options.NodeID != "" {
		variables["nodeID"] = options.NodeID
	}
	extended := ""
	if options.IncludeExtended {
		extended = "diskUtilBasisPoints loadAvg5MinMilli"
	}
	query := fmt.Sprintf(`query RSCNodeStats($after: String, $timeRange: TimeRangeInput, $aggregation: NodeStatsAggregationType, $nodeID: String%s) {
		clusterConnection(%sfirst: 100, after: $after) {
			nodes { id name clusterNodeStats(timeRange: $timeRange, aggregationType: $aggregation, cdmClusterNodeID: $nodeID) {
				clusterId nodeId time cpuStat usedMemoryStat iopsReadsPerSecond iopsWritesPerSecond
				readThroughputBytesPerSecond writeThroughputBytesPerSecond %s
			} }
			pageInfo { endCursor hasNextPage }
		}
	}`, filterVarDecl, filterArg, extended)
	var result []ClusterNodeStatsInfo
	seen := make(map[string]bool)
	samples := 0
	pages := 0
	for {
		if pages >= options.MaxPages {
			return nil, ErrIncompleteNodeStats
		}
		pages++
		body, _, err := request(ctx, client, endpoint, query, variables, nil, 1)
		if err != nil {
			if errors.Is(err, errResponseTooLarge) {
				return nil, ErrIncompleteNodeStats
			}
			return nil, err
		}
		var response struct {
			Data *struct {
				ClusterConnection *struct {
					Nodes *[]struct {
						ID      string      `json:"id"`
						Name    string      `json:"name"`
						Samples []NodeStats `json:"clusterNodeStats"`
					} `json:"nodes"`
					PageInfo *struct {
						EndCursor   *string `json:"endCursor"`
						HasNextPage *bool   `json:"hasNextPage"`
					} `json:"pageInfo"`
				} `json:"clusterConnection"`
			} `json:"data"`
			Errors []GraphQLError `json:"errors"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return nil, fmt.Errorf("parse RSC node statistics response: %w", err)
		}
		if len(response.Errors) > 0 {
			return nil, fmt.Errorf("RSC GraphQL error: %s", response.Errors[0].Message)
		}
		if response.Data == nil || response.Data.ClusterConnection == nil {
			return nil, ErrIncompleteNodeStats
		}
		connection := response.Data.ClusterConnection
		if connection.Nodes == nil || len(*connection.Nodes) > maxPageSize || connection.PageInfo == nil || connection.PageInfo.HasNextPage == nil {
			return nil, ErrIncompleteNodeStats
		}
		for _, cluster := range *connection.Nodes {
			if len(cluster.Samples) > options.MaxSamples-samples {
				return nil, ErrIncompleteNodeStats
			}
			samples += len(cluster.Samples)
			result = append(result, ClusterNodeStatsInfo{
				ClusterID: strings.TrimSpace(cluster.ID), ClusterName: strings.TrimSpace(cluster.Name), Samples: cluster.Samples,
			})
		}
		if !*connection.PageInfo.HasNextPage {
			break
		}
		cursor := connection.PageInfo.EndCursor
		if cursor == nil || *cursor == "" || len(*cursor) > maxCursorBytes || seen[*cursor] {
			return nil, errors.New("RSC node statistics pagination did not advance")
		}
		seen[*cursor] = true
		variables["after"] = *cursor
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("%w: RSC node statistics query returned no clusters", ErrIncompleteCluster)
	}
	return result, nil
}
