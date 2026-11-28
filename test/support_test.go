package dontforget_test

import (
	"github.com/deployagram/deployagram-go-dontforget-gotest-proxy-sarama-demo/dontforget"
)

// topicBase is Deployagram's qualified name for the cross-org topic. "__COLON__" stands in for ":".
const topicBase = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"

// consumerGroup is the group the application joins.
const consumerGroup = "boot-dont-forget"

var sampleSuggestion = dontforget.SuggestionMessage{
	Email: "vitest@nodejs.com",
	Suggestion: dontforget.BookSuggestion{
		Name:    "Refactoring",
		Edition: "1st",
		Format:  "paperback",
		Authors: []string{"Fowler Martin", "Beck Kent"},
	},
}

var expectedEmail = dontforget.EmailRequest{
	Email:   "vitest@nodejs.com",
	Subject: "Don't forget to check this out!",
	Body:    "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!",
}
