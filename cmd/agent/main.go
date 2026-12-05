// Command agent collects metrics from a host and sends them to ingest.
package main

import "watchtower/internal/service"

func main() {
	service.Main("agent", ":8081", nil)
}
