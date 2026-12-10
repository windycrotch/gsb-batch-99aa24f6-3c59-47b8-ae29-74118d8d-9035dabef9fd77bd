package models

// EventData is the business payload of an interaction event consumed by the
// recommender service.
type EventData struct {
	AccountId int    `json:"user_id"`
	ProductId string `json:"product_id"`
}

// Event is the message envelope published to Kafka. EventID is a stable,
// deterministic identifier of the business event (it matches the outbox
// idempotency key). Consumers can use it to deduplicate, so at-least-once
// delivery from the outbox relay can never amplify into duplicate recorded
// interactions on the recommender side.
type Event struct {
	EventID   string    `json:"event_id"`
	Type      string    `json:"type"`
	EventData EventData `json:"data"`
}
