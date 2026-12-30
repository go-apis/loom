// Package panics says what code of a service panicked with.
package panics

import "fmt"

// Text is the text of a value that recover gave. The value is the service's, and so are its methods Error, String and Format: if they
// panic, fmt catches that once, prints what they panicked with, and lets the panic of that one out. So the text is asked for
// here once, in a guard. If that panics, Text is the type, which runs no code of the service.
//
// Never format such a value anywhere else, nor give it to a logger, but with %T.
func Text(recovered any) (text string) {
	defer func() {
		if recover() != nil {
			text = fmt.Sprintf("a %T, whose text panicked too", recovered)
		}
	}()
	return fmt.Sprint(recovered)
}
