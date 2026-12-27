package server

import (
	"flag"
	"testing"
)

var openFindings = flag.Bool("quorum.open", false, "also run the tests of problems that are not fixed, which fail")

func skipUnlessOpen(t *testing.T) {
	t.Helper()
	if !*openFindings {
		t.Skip("a known problem with no fix in the code yet; run with -quorum.open to see it")
	}
}
