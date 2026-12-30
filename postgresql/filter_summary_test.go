package postgresql

import (
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/nbd-wtf/go-nostr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func summaryTestFilter() nostr.Filter {
	since := nostr.Timestamp(1700000000)
	return nostr.Filter{
		IDs:     []string{strings.Repeat("a", 64)},
		Kinds:   []int{1, 7},
		Authors: []string{strings.Repeat("b", 64), strings.Repeat("c", 64)},
		Tags:    nostr.TagMap{"p": {strings.Repeat("d", 64)}, "e": {"value-1", "value-2"}},
		Since:   &since,
		Limit:   20,
		Search:  "words",
	}
}

func TestFilterSummary(t *testing.T) {
	assert.Equal(t,
		"kinds=[1 7] ids=1 authors=2 tags=2 tag_values=3 since=true until=false limit=20 search=true",
		filterSummary(summaryTestFilter()))
	assert.Equal(t,
		"kinds=[] ids=0 authors=0 tags=0 tag_values=0 since=false until=false limit=0 search=false",
		filterSummary(nostr.Filter{}))
}

func TestFilterSummaryIsBounded(t *testing.T) {
	var filter nostr.Filter
	for i := 0; i < 500; i++ {
		filter.Kinds = append(filter.Kinds, i)
		filter.IDs = append(filter.IDs, strings.Repeat("a", 64))
	}
	got := filterSummary(filter)
	assert.Contains(t, got, "kinds=[0 1 2 3 4 5 6 7 8 9]+490 ids=500")
	assert.Less(t, len(got), 200)
}

// A query whose context has already ended logs the summary, not the values.
func TestQueryEventsCanceledContextLogsSummary(t *testing.T) {
	db, err := sqlx.Open("postgres", "host=127.0.0.1 port=1 sslmode=disable")
	require.NoError(t, err)
	defer db.Close()
	backend := &PostgresBackend{DB: db, QueryLimit: 100, QueryIDsLimit: 100,
		QueryAuthorsLimit: 100, QueryKindsLimit: 100, QueryTagsLimit: 100}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	r, w, err := os.Pipe()
	require.NoError(t, err)
	old := os.Stdout
	os.Stdout = w
	_, queryErr := backend.QueryEvents(ctx, summaryTestFilter())
	os.Stdout = old
	require.NoError(t, w.Close())
	out, err := io.ReadAll(r)
	require.NoError(t, err)

	assert.ErrorIs(t, queryErr, context.Canceled)
	assert.Contains(t, string(out), "QueryEvents: context error: context canceled for filter: kinds=[1 7] ids=1")
	for _, value := range []string{"aaaa", "bbbb", "cccc", "dddd", "value-1", "words"} {
		assert.NotContains(t, string(out), value)
	}
}
