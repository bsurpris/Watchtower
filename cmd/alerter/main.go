// Command alerter evaluates alert rules and sends notifications.
package main

import "watchtower/internal/service"

func main() {
	service.Main("alerter", ":8086", nil)
}
