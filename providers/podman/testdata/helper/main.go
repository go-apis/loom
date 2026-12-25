// Command helper is all there is in the image of the integration tests.
package main

import (
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

func main() {
	switch os.Args[1] {
	case "exit":
		code, err := strconv.Atoi(os.Args[2])
		if err != nil {
			os.Exit(100)
		}
		os.Exit(code)
	case "secret":
		if os.Getenv("TOKEN") != "sentinel" {
			os.Exit(101)
		}
	case "wait": // but not forever, if a test cannot clean up
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, syscall.SIGTERM)
		select {
		case <-stop:
		case <-time.After(10 * time.Minute):
		}
	default:
		os.Exit(102)
	}
}
