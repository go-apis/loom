package gen

import (
	"fmt"
	"testing"

	"github.com/go-apis/loom/sdl"
)

// Separate multi-file parsing (including validation) from regeneration
// (including gofmt). Neither benchmark measures disk I/O or Go compilation.
func BenchmarkSchemaPipeline(b *testing.B) {
	for _, n := range []int{1, 10, 100} {
		files := make([]sdl.File, n)
		for i := range files {
			files[i] = sdl.File{Path: fmt.Sprintf("item%03d.loom", i), Src: fmt.Sprintf(`service shop
aggregate Item%[1]d {
 state { price: int }
 command PriceItem%[1]d { price: int! } -> Item%[1]dPriced
 event Item%[1]dPriced { price: int! }
}`, i)}
		}
		b.Run(fmt.Sprintf("parse/files=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				schema, err := sdl.ParseFiles(files)
				if err != nil {
					b.Fatal(err)
				}
				if len(schema.Aggregates) != n {
					b.Fatalf("got %d aggregates", len(schema.Aggregates))
				}
			}
		})
		b.Run(fmt.Sprintf("render/files=%d", n), func(b *testing.B) {
			schema, err := sdl.ParseFiles(files)
			if err != nil {
				b.Fatal(err)
			}
			cfg := Config{Package: "shop", Module: "example.com/shop"}
			b.ReportAllocs()
			for b.Loop() {
				out, err := Render(schema, cfg)
				if err != nil {
					b.Fatal(err)
				}
				if len(out) < n {
					b.Fatalf("got %d files", len(out))
				}
			}
		})
	}
}
