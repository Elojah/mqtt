package main

func Example() {
	main()

	// Output:
	// status/gateway is online, retained false
	// gateway: mqtt: connection lost: io: read/write on closed pipe
	// status/gateway is offline, retained false
	// later: status/gateway is offline, retained true
}
