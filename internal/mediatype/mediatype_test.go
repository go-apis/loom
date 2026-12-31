package mediatype

import "testing"

func TestSniffed(t *testing.T) {
	for head, want := range map[string]string{
		"\x89PNG\r\n\x1a\n": "image/png",
		"%PDF-1.7":          "application/pdf",
		"plain words":       "text/plain",
		"\x00\x01\x02\x03":  "application/octet-stream",
	} {
		if got := Sniff([]byte(head)); got != want {
			t.Errorf("Sniff(%q) = %s, want %s", head, got, want)
		}
	}
}

func TestNames(t *testing.T) {
	for name, want := range map[string]bool{
		"image/png": true, "IMAGE/PNG": true, "audio/wav": true, "application/xml": true,
		"text/csv": false, "image/*": false, "application/octet-stream": false,
		"text/plain; charset=utf-8": false, "": false,
	} {
		if got := Recognized(name); got != want {
			t.Errorf("Recognized(%q) = %v", name, got)
		}
	}
	for alias, name := range aliases {
		if !Recognized(name) {
			t.Errorf("%s is another name for %s, which is not known", alias, name)
		}
	}
	if !In([]string{"audio/wav"}, "audio/wave") || !In([]string{"text/plain"}, "Text/Plain; charset=utf-8") {
		t.Error("another spelling of a listed type is not in the list")
	}
	if In([]string{"image/png"}, "image/jpeg") || In([]string{"image/png"}, "") {
		t.Error("an unlisted type is in the list")
	}
}
