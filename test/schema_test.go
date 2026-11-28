package dontforget_test

import "os"

func readSchema() (string, error) {
	data, err := os.ReadFile("resources/dont_forget_message.avsc")
	return string(data), err
}
