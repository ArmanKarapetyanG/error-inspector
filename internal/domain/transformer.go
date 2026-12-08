package domain

// Transformer contains optional JSONata expressions applied only to the outgoing message.
type Transformer struct {
	Payload string
	Headers string
}
