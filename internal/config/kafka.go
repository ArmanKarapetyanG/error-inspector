package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"strings"
	"time"
)

// LogMessagePolicy selects how much of a consumed message reaches the log.
type LogMessagePolicy string

const (
	LogMessagePolicyNone LogMessagePolicy = "none"
	LogMessagePolicyKey  LogMessagePolicy = "key"
	LogMessagePolicyFull LogMessagePolicy = "full"
)

type KafkaConfig struct {
	Connection KafkaConnection `yaml:"connection" envPrefix:"KAFKA_"`
	Consumers  ConsumersConfig `yaml:"consumers"`
	Producers  ProducersConfig `yaml:"producers"`
}

// KafkaConnection holds the seed brokers and optional mutual-TLS material.
type KafkaConnection struct {
	Hosts                  string `yaml:"hosts" env:"HOSTS"`
	AllowAutoTopicCreation bool   `yaml:"allowAutoTopicCreation" env:"ALLOW_AUTO_TOPIC_CREATION"`
	CertificatePem         string `yaml:"certificatePem" env:"CERTIFICATE_PEM"`
	KeyPem                 string `yaml:"keyPem" env:"KEY_PEM"`
	CaPem                  string `yaml:"caPem" env:"CA_PEM"`
}

type ConsumersConfig struct {
	Errors HandlerConfig `yaml:"errors"`
}

type HandlerConfig struct {
	Topic string `yaml:"topic"`
	// StartOffset applies when the group has no committed offset: "earliest" or "latest".
	StartOffset       string           `yaml:"startOffset"`
	LogMessagePolicy  LogMessagePolicy `yaml:"logMessagePolicy"`
	LeaveTimeout      time.Duration    `yaml:"leaveTimeout"`
	Disabled          bool             `yaml:"disabled"`
	AppName           string           `yaml:"appName"`
	Threads           int              `yaml:"threads"`
	ErrorBackoffDelay time.Duration    `yaml:"errorBackoffDelay"`
	ProcessingTimeout time.Duration    `yaml:"processingTimeout"`
}

type ProducersConfig struct {
	Resend ProducerConfig `yaml:"resend"`
}

type ProducerConfig struct {
	MaxRecordBatchBytes int32         `yaml:"maxRecordBatchBytes"`
	Compression         string        `yaml:"compression"`
	DeliveryTimeout     time.Duration `yaml:"deliveryTimeout"`
	MaxBufferedRecords  int           `yaml:"maxBufferedRecords"`
}

// Brokers returns the trimmed seed broker addresses.
func (c KafkaConnection) Brokers() []string {
	hosts := strings.Split(c.Hosts, ",")
	for i := range hosts {
		hosts[i] = strings.TrimSpace(hosts[i])
	}

	return hosts
}

// TLS returns nil for a plaintext connection. A CA alone enables server
// verification; a certificate and key add client authentication.
func (c KafkaConnection) TLS() (*tls.Config, error) {
	if c.CaPem == "" && c.CertificatePem == "" && c.KeyPem == "" {
		return nil, nil //nolint:nilnil // No TLS material means a plaintext listener.
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if c.CaPem != "" {
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM([]byte(c.CaPem)) {
			return nil, errors.New("kafka.connection.caPem contains no certificate")
		}
	}
	if c.CertificatePem != "" || c.KeyPem != "" {
		pair, err := tls.X509KeyPair([]byte(c.CertificatePem), []byte(c.KeyPem))
		if err != nil {
			return nil, fmt.Errorf("kafka client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}

	return cfg, nil
}

func (c *KafkaConfig) validate() error {
	for host := range strings.SplitSeq(c.Connection.Hosts, ",") {
		if strings.TrimSpace(host) == "" {
			return errors.New("kafka.connection.hosts contains an empty address")
		}
	}
	if c.Producers.Resend.DeliveryTimeout <= 0 {
		return errors.New("kafka.producers.resend.deliveryTimeout must be positive")
	}

	return c.Consumers.Errors.validate()
}

func (consumer HandlerConfig) validate() error {
	if consumer.Disabled {
		return nil
	}
	if consumer.LeaveTimeout <= 0 {
		return errors.New("kafka.consumers.errors.leaveTimeout must be positive")
	}
	if strings.TrimSpace(consumer.Topic) == "" {
		return errors.New("kafka.consumers.errors.topic is required")
	}
	switch consumer.StartOffset {
	case "", "earliest", "latest":
	default:
		return errors.New("kafka.consumers.errors.startOffset must be earliest or latest")
	}
	switch consumer.LogMessagePolicy {
	case "", LogMessagePolicyNone, LogMessagePolicyKey, LogMessagePolicyFull:
	default:
		return errors.New("kafka.consumers.errors.logMessagePolicy must be none, key or full")
	}
	if consumer.Threads < 1 || consumer.ErrorBackoffDelay <= 0 || consumer.ProcessingTimeout <= 0 {
		return errors.New("kafka.consumers.errors requires positive threads, errorBackoffDelay and processingTimeout")
	}

	return nil
}
