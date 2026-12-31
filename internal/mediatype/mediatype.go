// Package mediatype tells what a file is from its first bytes, and which
// types can be told that way.
package mediatype

import (
	"mime"
	"net/http"
	"slices"
	"strings"
)

// SniffLen is how many leading bytes Sniff looks at.
const SniffLen = 512

// known are the types http.DetectContentType answers, less
// application/octet-stream, which is its word for "cannot tell".
var known = []string{
	"application/ogg",
	"application/pdf",
	"application/postscript",
	"application/vnd.ms-fontobject",
	"application/wasm",
	"application/x-gzip",
	"application/x-rar-compressed",
	"application/zip",
	"audio/aiff",
	"audio/midi",
	"audio/mpeg",
	"audio/wave",
	"font/collection",
	"font/otf",
	"font/ttf",
	"font/woff",
	"font/woff2",
	"image/bmp",
	"image/gif",
	"image/jpeg",
	"image/png",
	"image/webp",
	"image/x-icon",
	"text/html",
	"text/plain",
	"text/xml",
	"video/avi",
	"video/mp4",
	"video/webm",
}

// aliases are other names in common use for the same formats.
var aliases = map[string]string{
	"application/gzip":         "application/x-gzip",
	"application/vnd.rar":      "application/x-rar-compressed",
	"application/xml":          "text/xml",
	"audio/wav":                "audio/wave",
	"audio/x-wav":              "audio/wave",
	"audio/x-aiff":             "audio/aiff",
	"image/jpg":                "image/jpeg",
	"image/vnd.microsoft.icon": "image/x-icon",
	"video/x-msvideo":          "video/avi",
}

// Known lists the types Sniff can answer.
func Known() []string { return slices.Clone(known) }

// Recognized reports whether Sniff can tell the type name, which carries no
// parameters, or a type it is another name for.
func Recognized(name string) bool {
	return slices.Contains(known, canonical(name))
}

// Same reports whether two media types name one format, whatever their
// parameters.
func Same(a, b string) bool { return canonical(base(a)) == canonical(base(b)) }

// In reports whether a media type is one of types.
func In(types []string, name string) bool {
	return slices.ContainsFunc(types, func(t string) bool { return Same(t, name) })
}

// Sniff is the media type of content that starts with head, without
// parameters: application/octet-stream when the bytes do not say.
func Sniff(head []byte) string { return base(http.DetectContentType(head)) }

func base(name string) string {
	if b, _, err := mime.ParseMediaType(name); err == nil {
		return b
	}
	return name
}

func canonical(name string) string {
	name = strings.ToLower(name)
	if to, ok := aliases[name]; ok {
		return to
	}
	return name
}
