package delivery

import (
	"errors"
	"net/url"
	"regexp"
)

type Settings struct {
	Kind           string `json:"kind"`
	Disabled       bool   `json:"disabled,omitempty"`
	URL            string `json:"url,omitempty"`
	Method         string `json:"method,omitempty"`
	SigningKeyEnv  string `json:"signing_key_env,omitempty"`
	FunctionARN    string `json:"function_arn,omitempty"`
	InvocationMode string `json:"invocation_mode,omitempty"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty"`
	MaxAttempts    int    `json:"max_attempts,omitempty"`
}

var lambdaARN = regexp.MustCompile(`^arn:(aws|aws-cn|aws-us-gov):lambda:([a-z0-9-]+):[0-9]{12}:function:[A-Za-z0-9_-]+(:[A-Za-z0-9_$-]+)?$`)
var secretRef = regexp.MustCompile(`^METEOR_DESTINATION_SECRET_[A-Z0-9_]{1,80}$`)

func HTTPSURL(value string) (*url.URL, error) {
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" ||
		u.ForceQuery || u.Fragment != "" || (u.Port() != "" && u.Port() != "443") {
		return nil, errors.New("use an HTTPS URL on port 443 without credentials, a query, or a fragment")
	}

	return u, nil
}

func (s *Settings) Validate() error {
	if s.TimeoutSeconds == 0 {
		s.TimeoutSeconds = 5
	}
	if s.MaxAttempts == 0 {
		s.MaxAttempts = 5
	}

	if s.TimeoutSeconds < 1 || s.TimeoutSeconds > 10 || s.MaxAttempts < 1 || s.MaxAttempts > 10 {
		return errors.New("timeout_seconds and max_attempts must each be between 1 and 10")
	}

	switch s.Kind {
	case "https":
		if _, err := HTTPSURL(s.URL); err != nil {
			return err
		}
		if s.Method == "" {
			s.Method = "POST"
		}

		if (s.Method != "POST" && s.Method != "PUT") || s.FunctionARN != "" || s.InvocationMode != "" ||
			(s.SigningKeyEnv != "" && !secretRef.MatchString(s.SigningKeyEnv)) {
			return errors.New("HTTPS accepts POST or PUT and an optional METEOR_DESTINATION_SECRET_ environment reference")
		}
	case "lambda":
		if s.InvocationMode == "" {
			s.InvocationMode = "Event"
		}

		if !lambdaARN.MatchString(s.FunctionARN) || (s.InvocationMode != "Event" && s.InvocationMode != "RequestResponse") ||
			s.URL != "" || s.Method != "" || s.SigningKeyEnv != "" {
			return errors.New("Lambda requires a function ARN and an Event or RequestResponse invocation mode")
		}
	default:
		return errors.New("destination kind must be https or lambda")
	}
	return nil
}
