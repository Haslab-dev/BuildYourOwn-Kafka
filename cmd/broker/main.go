package main

import (
	"log"

	"github.com/build-your-own/kafka-broker/internal/broker"
)

func main() {
	b := broker.NewBroker(9092, "./data")
	if err := b.Start(); err != nil {
		log.Fatal(err)
	}
}
