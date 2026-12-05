// Command loadgen generates synthetic metrics to load test ingest.
package main

import "watchtower/internal/service"

func main() {
	service.Main("loadgen", ":8087", nil)
}
