package kafka

import "errors"

// FailOpHeaderKey names the header a failing consumer attaches before routing
// a message to the dead-letter topic.
const FailOpHeaderKey = "fail_op"

var errFailOpHeaderNotFound = errors.New("fail_op header not found")

// FailOpHeader is the JSON document carried in the fail_op header. It records
// where the message came from and where a retry must be sent.
type FailOpHeader struct {
	Type             string `json:"type,omitempty"`
	OperationType    string `json:"operation_type,omitempty"`
	OriginTopic      string `json:"origin_topic"`
	OriginRetryTopic string `json:"origin_retry_topic"`
	OriginGroupID    string `json:"origin_group_id"`
	ServiceName      string `json:"service_name"`
	Cause            string `json:"cause"`
}
