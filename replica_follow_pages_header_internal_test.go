package litestream

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"

	"github.com/superfly/ltx"
)

// An apply rewrites the page 1 header (change counter, database size,
// version-valid-for) whether or not the file holds page 1, so the pages
// record names page 1 for every completed apply.
func TestApplyLTXFile_FollowPages_HeaderRewriteNamesPage1(t *testing.T) {
	const pageSize = 4096

	info := &ltx.FileInfo{Level: 0, MinTXID: 20, MaxTXID: 21}
	data := mustBuildPagesLTX(t, info.MinTXID, info.MaxTXID, pageSize, 12, []uint32{2, 4})
	r := NewReplicaWithClient(nil, &followTestReplicaClient{
		OpenLTXFileFunc: func(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(data)), nil
		},
	})
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()
	r.followPagesPath = FollowPagesPath(f.Name())

	before := make([]byte, 100)
	if _, err := f.ReadAt(before, 0); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if err := r.applyLTXFile(context.Background(), f, info, pageSize, 0); err != nil {
		t.Fatalf("applyLTXFile: %v", err)
	}
	after := make([]byte, 100)
	if _, err := f.ReadAt(after, 0); err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(before, after) {
		t.Fatal("expected the apply to rewrite the page 1 header")
	}

	lines := mustReadPagesFile(t, r.followPagesPath)
	last := lines[len(lines)-1]
	fields := strings.Fields(last)
	if len(fields) != 5 || fields[3] != "ok" {
		t.Fatalf("unexpected record: %q", last)
	}
	if got, want := fields[4], "1-2,4"; got != want {
		t.Fatalf("pages=%q, want %q", got, want)
	}
}
