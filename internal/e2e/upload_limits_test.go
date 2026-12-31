package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/orders"
	ordersgen "github.com/go-apis/loom/internal/e2e/orders/loomgen"
)

const (
	scanLimit = 1024 // ContractScan's max_bytes
	pngMagic  = "\x89PNG\r\n\x1a\n"
	jpegMagic = "\xff\xd8\xff"
)

func fileOf(magic string, size int) []byte {
	return append([]byte(magic), make([]byte, size-len(magic))...)
}

// TestProductGapG64 uploads files to ContractScan, which takes PNG and JPEG
// up to 1024 bytes, with what the client says of them always within that.
func TestProductGapG64(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		mux := http.NewServeMux()
		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)
		blobs := &partsStore{DirBlobStore: loom.NewDirBlobStore(t.TempDir(), srv.URL+"/blobs"), sent: map[string][]byte{}}
		mux.Handle("/blobs/", http.StripPrefix("/blobs", blobs))
		cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: orders.NewRegistry(), Blobs: blobs, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cli.Close(context.WithoutCancel(t.Context())) })
		if err := cli.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		mux.Handle("/loom/", http.StripPrefix("/loom", cli.HTTPHandler()))
		f := &scanFixture{cli: cli, blobs: blobs, url: srv.URL}

		for _, c := range []struct {
			name, claimed string
			content       []byte
			takenAs       string // "" when refused
		}{
			{"AtLimit", "image/png", fileOf(pngMagic, scanLimit), "image/png"},
			{"OneByteOver", "image/png", fileOf(pngMagic, scanLimit+1), ""},
			{"FarOver", "image/png", fileOf(pngMagic, 64*scanLimit), ""},
			{"AnotherType", "image/png", fileOf("%PDF-1.7", 100), ""},
			{"Text", "image/png", []byte("<script>alert(1)</script>"), ""},
			{"UnknownType", "image/png", fileOf("\x00\x01\x02", 100), ""},
			{"NothingClaimed", "", fileOf(jpegMagic, 100), "image/jpeg"},
			{"TheOtherPermittedType", "image/png", fileOf(jpegMagic, 100), "image/jpeg"},
		} {
			t.Run(c.name, func(t *testing.T) {
				t.Run("Chunks", func(t *testing.T) { f.upload(t, c.claimed, c.content, c.takenAs, f.sendChunk) })
				t.Run("Parts", func(t *testing.T) { f.upload(t, c.claimed, c.content, c.takenAs, f.sendParts) })
			})
		}
		t.Run("ClaimRefused", f.claimRefused)
		t.Run("DeleteRetried", f.deleteRetried)
		t.Run("Unlimited", f.unlimited)
	})
}

type scanFixture struct {
	cli   *loom.Client
	blobs *partsStore
	url   string
}

// partsStore is the dev store with the s3-multipart dialect beside its own:
// a session's file is what a test put in sent.
type partsStore struct {
	*loom.DirBlobStore
	sent      map[string][]byte
	deleteErr error
}

func (s *partsStore) SignPart(context.Context, string, int) (string, error) {
	return "", errors.New("not used")
}

func (s *partsStore) CompleteUpload(ctx context.Context, key string, _ []loom.CompletedPart) (string, error) {
	key = strings.ReplaceAll(key, "~", "/")
	return key, s.Put(ctx, loom.UploadInit{Key: key, ContentType: "image/png", Metadata: map[string]string{"loom_file_id": key[strings.LastIndex(key, "/")+1:]}}, bytes.NewReader(s.sent[key]))
}

func (s *partsStore) Delete(ctx context.Context, key string) error {
	if s.deleteErr != nil {
		return s.deleteErr
	}
	return s.DirBlobStore.Delete(ctx, key)
}

func (f *scanFixture) order(t *testing.T) uuid.UUID {
	t.Helper()
	id := uuid.New()
	if err := f.cli.Dispatch(t.Context(), &ordersgen.PlaceOrder{
		CommandBase: loom.CommandBase{AggregateID: id, Namespace: "acme"},
		CustomerId:  uuid.New(),
		Items:       []ordersgen.OrderItem{{Sku: "sku-1", Quantity: 1, PriceCents: 100}},
		Currency:    "USD",
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *scanFixture) contract(t *testing.T, id uuid.UUID) (*loom.FileRef, int) {
	t.Helper()
	state, version, err := f.cli.Load(t.Context(), "Order", "acme", id)
	if err != nil {
		t.Fatal(err)
	}
	return state.(*ordersgen.Order).Contract, int(version)
}

func (f *scanFixture) open(t *testing.T, upload string, id uuid.UUID, claimed string, size int) *loom.Upload {
	t.Helper()
	up, err := f.cli.CreateUpload(t.Context(), loom.UploadRequest{Upload: upload, Namespace: "acme", StreamID: id, Name: "scan.png", ContentType: claimed, Size: int64(size)})
	if err != nil {
		t.Fatal(err)
	}
	return up
}

func answer(t *testing.T, req *http.Request) (int, string) {
	t.Helper()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

// sendChunk sends the content as one chunk that says it has the size the
// session was opened for.
func (f *scanFixture) sendChunk(t *testing.T, up *loom.Upload, content []byte) (int, string) {
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, up.URL, bytes.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", up.File.Size-1, up.File.Size))
	return answer(t, req)
}

func (f *scanFixture) sendParts(t *testing.T, up *loom.Upload, content []byte) (int, string) {
	f.blobs.sent[up.File.Key] = content
	session := strings.ReplaceAll(up.File.Key, "/", "~")
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, f.url+"/loom/uploads/"+session+"/complete", strings.NewReader(`{"parts":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	return answer(t, req)
}

func (f *scanFixture) upload(t *testing.T, claimed string, content []byte, takenAs string, send func(*testing.T, *loom.Upload, []byte) (int, string)) {
	id := f.order(t)
	up := f.open(t, "ContractScan", id, claimed, min(len(content), scanLimit))
	status, body := send(t, up, content)
	ref, version := f.contract(t, id)
	stored, err := f.blobs.Stat(t.Context(), up.File.Key)
	if err != nil {
		t.Fatal(err)
	}
	again := f.cli.FinalizeUpload(t.Context(), up.File.Key)
	_, after := f.contract(t, id)

	if takenAs != "" {
		if status != http.StatusOK || version != 3 || ref == nil || stored == nil {
			t.Fatalf("not taken: %d %s, version %d, contract %+v, stored %+v", status, body, version, ref, stored)
		}
		if ref.Size != int64(len(content)) || ref.ContentType != takenAs || ref.ID != up.File.ID {
			t.Fatalf("recorded as %+v, want %d bytes of %s", ref, len(content), takenAs)
		}
		if again != nil || after != 3 {
			t.Fatalf("finalized again: %v, version %d", again, after)
		}
		return
	}
	// version 2 is `on started`: AttachContract never ran
	if status != http.StatusUnprocessableEntity || !strings.Contains(body, "upload rejected") || version != 2 || ref != nil {
		t.Fatalf("not refused: %d %s, version %d, contract %+v", status, body, version, ref)
	}
	if stored != nil {
		t.Fatalf("the refused object is still stored: %+v", stored)
	}
	if !errors.Is(again, loom.ErrUploadRejected) || after != 2 {
		t.Fatalf("finalized again: %v, version %d", again, after)
	}
}

// claimRefused: no session opens, and `on started` does not run, for a file
// that its own client puts outside the limits.
func (f *scanFixture) claimRefused(t *testing.T) {
	id := f.order(t)
	for _, c := range []struct {
		contentType string
		size        int64
	}{{"image/png", scanLimit + 1}, {"application/pdf", 10}} {
		body, _ := json.Marshal(loom.UploadRequest{Upload: "ContractScan", Namespace: "acme", StreamID: id, ContentType: c.contentType, Size: c.size})
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, f.url+"/loom/uploads", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if status, said := answer(t, req); status != http.StatusUnprocessableEntity || !strings.Contains(said, "upload rejected") {
			t.Errorf("%+v: %d %s", c, status, said)
		}
	}
	if _, version := f.contract(t, id); version != 1 {
		t.Errorf("version %d, want 1", version)
	}
}

// deleteRetried: a refused object the store fails to delete is an ordinary
// failure, so its signal comes again and the object goes then.
func (f *scanFixture) deleteRetried(t *testing.T) {
	id := f.order(t)
	up := f.open(t, "ContractScan", id, "image/png", 10)
	f.blobs.deleteErr = errors.New("store is down")
	status, body := f.sendChunk(t, up, fileOf(pngMagic, scanLimit+1))
	f.blobs.deleteErr = nil
	if status != http.StatusInternalServerError {
		t.Errorf("while the store is down: %d %s", status, body)
	}
	if err := f.cli.FinalizeUpload(t.Context(), up.File.Key); !errors.Is(err, loom.ErrUploadRejected) {
		t.Errorf("once it is back: %v", err)
	}
	if info, err := f.blobs.Stat(t.Context(), up.File.Key); err != nil || info != nil {
		t.Errorf("still stored: %+v %v", info, err)
	}
	if ref, version := f.contract(t, id); ref != nil || version != 2 {
		t.Errorf("contract %+v, version %d", ref, version)
	}
}

// unlimited: an upload that declares no limits takes any file as before.
func (f *scanFixture) unlimited(t *testing.T) {
	id := f.order(t)
	content := fileOf("%PDF-1.7", 4*scanLimit)
	up := f.open(t, "Contract", id, "image/png", len(content))
	if status, body := f.sendChunk(t, up, content); status != http.StatusOK {
		t.Fatalf("%d %s", status, body)
	}
	if ref, _ := f.contract(t, id); ref == nil || ref.Size != int64(len(content)) || ref.ContentType != "image/png" {
		t.Errorf("contract %+v", ref)
	}
}
