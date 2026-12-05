// Command query evaluates queries against storage.
package main

import "watchtower/internal/service"

func main() {
	service.Main("query", ":8085", nil)
}
