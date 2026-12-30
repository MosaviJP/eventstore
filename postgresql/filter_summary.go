package postgresql

import (
	"fmt"

	"github.com/nbd-wtf/go-nostr"
)

// maxSummaryKinds caps how many kinds filterSummary lists.
const maxSummaryKinds = 10

// filterSummary returns a short, bounded description of a filter for log
// lines: the kinds plus the number of values in each other field.
func filterSummary(filter nostr.Filter) string {
	kinds := filter.Kinds
	more := ""
	if len(kinds) > maxSummaryKinds {
		more = fmt.Sprintf("+%d", len(kinds)-maxSummaryKinds)
		kinds = kinds[:maxSummaryKinds]
	}
	tagValues := 0
	for _, values := range filter.Tags {
		tagValues += len(values)
	}
	return fmt.Sprintf("kinds=%v%s ids=%d authors=%d tags=%d tag_values=%d since=%t until=%t limit=%d search=%t",
		kinds, more, len(filter.IDs), len(filter.Authors), len(filter.Tags), tagValues,
		filter.Since != nil, filter.Until != nil, filter.Limit, filter.Search != "")
}
