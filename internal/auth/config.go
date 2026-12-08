package auth

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// Config selects the token issuer and groups allowed to read or change records.
type Config struct {
	Enabled     *bool         `yaml:"enabled" env:"ENABLED"`
	Issuer      string        `yaml:"issuer" env:"ISSUER"`
	JWKSURL     string        `yaml:"jwksURL" env:"JWKS_URL"`
	JWKSTimeout time.Duration `yaml:"jwksTimeout" env:"JWKS_TIMEOUT"`
	Audience    string        `yaml:"audience" env:"AUDIENCE"`
	ReadGroups  []string      `yaml:"readGroups" env:"READ_GROUPS" envSeparator:","`
	WriteGroups []string      `yaml:"writeGroups" env:"WRITE_GROUPS" envSeparator:","`
}

func (c Config) validate() error {
	if err := validateURL("issuer", c.Issuer); err != nil {
		return err
	}
	if err := validateURL("jwksURL", c.JWKSURL); err != nil {
		return err
	}
	if strings.TrimSpace(c.Audience) == "" {
		return errors.New("audience is required")
	}
	if len(c.ReadGroups)+len(c.WriteGroups) == 0 {
		return errors.New("at least one read or write group is required")
	}
	for _, groups := range [][]string{c.ReadGroups, c.WriteGroups} {
		for _, group := range groups {
			if strings.TrimSpace(group) == "" {
				return errors.New("access groups must not be empty")
			}
		}
	}
	if c.JWKSTimeout <= 0 {
		return errors.New("jwksTimeout must be positive")
	}

	return nil
}

func validateURL(name, value string) error {
	parsed, err := url.Parse(value)
	if err != nil {
		return fmt.Errorf("parse %s: %w", name, err)
	}
	if parsed.Scheme != "https" || parsed.Hostname() == "" {
		return fmt.Errorf("%s must be an absolute https URL", name)
	}
	if parsed.User != nil || parsed.Fragment != "" {
		return fmt.Errorf("%s must not contain credentials or a fragment", name)
	}

	return nil
}
