package main

func Example() {
	main()

	// Output:
	// granted: QoS 1 and 0
	// sensors/north/unit: celsius, QoS 0, retained true
	// sensors/north/temperature: 21.5, QoS 1, retained false
	// sensors/south/temperature: 19.0, QoS 1, retained false
	// sensors/north/humidity: 45, QoS 0, retained false
}
