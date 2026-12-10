package jobs

import (
	"context"
	_ "embed"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"github.com/samiursakib/slot-relay/internal/scheduler"
)

//go:embed dataset.csv
var dataset string

type categoryTotal struct {
	Category string `json:"category"`
	Total    int64  `json:"total"`
}

func Run(ctx context.Context, kind string) (json.RawMessage, error) {
	if kind != scheduler.AnalyzeDataset {
		return nil, fmt.Errorf("unsupported job kind %q", kind)
	}
	reader := csv.NewReader(strings.NewReader(dataset))
	header, err := reader.Read()
	if err != nil {
		return nil, fmt.Errorf("read CSV header: %w", err)
	}
	if len(header) != 2 || header[0] != "category" || header[1] != "amount" {
		return nil, errors.New("expected CSV columns category and amount")
	}

	var result struct {
		RowCount      int             `json:"row_count"`
		Total         int64           `json:"total"`
		TopCategories []categoryTotal `json:"top_categories"`
	}
	totals := make(map[string]int64)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read CSV record: %w", err)
		}
		amount, err := strconv.ParseInt(row[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("read CSV amount: %w", err)
		}
		result.RowCount++
		result.Total += amount
		totals[row[0]] += amount
	}

	result.TopCategories = make([]categoryTotal, 0, len(totals))
	for category, total := range totals {
		result.TopCategories = append(result.TopCategories, categoryTotal{Category: category, Total: total})
	}
	sort.Slice(result.TopCategories, func(i, j int) bool {
		a, b := result.TopCategories[i], result.TopCategories[j]
		if a.Total == b.Total {
			return a.Category < b.Category
		}
		return a.Total > b.Total
	})
	if len(result.TopCategories) > 3 {
		result.TopCategories = result.TopCategories[:3]
	}
	return json.Marshal(result)
}
