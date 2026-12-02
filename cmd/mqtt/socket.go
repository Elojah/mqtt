package main

import (
	"fmt"
	"os"
	"path/filepath"
)

// maxSocketPath is the longest path of a unix socket on Linux: sun_path's 108 bytes, less the NUL ending it.
const maxSocketPath = 107

// defaultSocket returns where mqttd listens unless told otherwise, and where mqtt connects: $MQTT_SOCKET, or mqtt.sock
// in $XDG_RUNTIME_DIR, or else in the temporary directory, named for the user.
func defaultSocket() string {
	if path := os.Getenv("MQTT_SOCKET"); path != "" {
		return path
	}
	if dir := os.Getenv("XDG_RUNTIME_DIR"); dir != "" {
		return filepath.Join(dir, "mqtt.sock")
	}

	return filepath.Join(os.TempDir(), fmt.Sprintf("mqtt-%d.sock", os.Getuid()))
}

// checkSocket returns a *usageError for a path no unix socket takes, which the kernel would refuse as an invalid
// argument.
func checkSocket(path string) error {
	switch {
	case path == "":
		return usagef("empty socket path")
	case len(path) > maxSocketPath:
		return usagef("socket path too long, %d bytes: want %d at most", len(path), maxSocketPath)
	default:
		return nil
	}
}
