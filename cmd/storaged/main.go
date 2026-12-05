// Command storaged serves the pkg/tsdb storage engine over the network.
package main

import "watchtower/internal/service"

func main() {
	service.Main("storaged", ":8084", nil)
}
