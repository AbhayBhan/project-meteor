package delivery

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/smithy-go"
)

type Result struct {
	State      string
	Code       string
	HTTPStatus int
}

type LambdaClient interface {
	Invoke(context.Context, *lambda.InvokeInput, ...func(*lambda.Options)) (*lambda.InvokeOutput, error)
}

type Forwarder struct {
	HTTP        *http.Client
	HostAllowed func(string) bool
	Lambda      func(context.Context, string) (LambdaClient, error)
}

var blockedNets = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("64:ff9b::/96"), netip.MustParsePrefix("64:ff9b:1::/48"), netip.MustParsePrefix("2002::/16"),
}

func publicIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Zone() != "" {
		return false
	}

	for _, prefix := range blockedNets {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

var errTargetBlocked = errors.New("destination address is blocked")

func NewForwarder(hosts string, enableLambda bool) Forwarder {
	allowed := map[string]bool{}
	for _, host := range strings.Split(hosts, ",") {
		if host = strings.ToLower(strings.TrimSpace(host)); host != "" {
			allowed[host] = true
		}
	}

	checkHost := func(host string) bool { return allowed[strings.ToLower(host)] }
	dialer := &net.Dialer{Timeout: 4 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		ForceAttemptHTTP2: true, MaxIdleConns: 32, MaxIdleConnsPerHost: 4, IdleConnTimeout: 30 * time.Second,
		TLSHandshakeTimeout: 4 * time.Second, MaxResponseHeaderBytes: 16 << 10,
		DialContext: func(ctx context.Context, network, destination string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(destination)
			if err != nil || port != "443" || !checkHost(host) {
				return nil, errTargetBlocked
			}

			addresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
			if err != nil {
				return nil, err
			}

			for _, ip := range addresses {
				if !publicIP(ip) {
					return nil, errTargetBlocked
				}
			}

			// Connect to a checked IP and retain the original host for TLS verification.
			for _, ip := range addresses {
				connection, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
				if err == nil {
					return connection, nil
				}
			}
			return nil, errors.New("could not connect to destination")
		},
	}
	forwarder := Forwarder{HostAllowed: checkHost, HTTP: &http.Client{Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if enableLambda {
		forwarder.Lambda = func(ctx context.Context, region string) (LambdaClient, error) {
			cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region), config.WithRetryMaxAttempts(1))
			if err != nil {
				return nil, err
			}
			return lambda.NewFromConfig(cfg), nil
		}
	}

	return forwarder
}

func (f Forwarder) Send(ctx context.Context, job Job) Result {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(job.Settings.TimeoutSeconds)*time.Second)
	defer cancel()
	if job.Settings.Kind == "lambda" {
		return f.invokeLambda(ctx, job)
	}
	return f.sendHTTP(ctx, job)
}

func (f Forwarder) sendHTTP(ctx context.Context, job Job) Result {
	u, err := HTTPSURL(job.Settings.URL)
	if err != nil || !f.HostAllowed(u.Hostname()) {
		return Result{State: "failed", Code: "destination_host_blocked"}
	}

	request, err := http.NewRequestWithContext(ctx, job.Settings.Method, u.String(), bytes.NewReader(job.Body))
	if err != nil {
		return Result{State: "failed", Code: "destination_request_invalid"}
	}

	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", job.ID)
	request.Header.Set("X-Meteor-Event-ID", job.EventID)
	if reference := job.Settings.SigningKeyEnv; reference != "" {
		key := os.Getenv(reference)
		if !secretRef.MatchString(reference) || key == "" {
			return Result{State: "failed", Code: "signing_key_unavailable"}
		}

		stamp := strconv.FormatInt(time.Now().Unix(), 10)
		mac := hmac.New(sha256.New, []byte(key))
		mac.Write([]byte(stamp + "."))
		mac.Write(job.Body)
		request.Header.Set("X-Meteor-Timestamp", stamp)
		request.Header.Set("X-Meteor-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}

	response, err := f.HTTP.Do(request)
	if err != nil {
		if errors.Is(err, errTargetBlocked) {
			return Result{State: "failed", Code: "destination_host_blocked"}
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return Result{State: "retrying", Code: "destination_timeout"}
		}
		return Result{State: "retrying", Code: "destination_network_error"}
	}
	defer response.Body.Close()
	status := response.StatusCode
	if (status >= 200 && status <= 299) || (status == 409 && response.Header.Get("Idempotency-Replayed") == "true" &&
		response.Header.Get("Idempotency-Key") == job.ID) {
		return Result{State: "delivered", HTTPStatus: status}
	}

	if status == 408 || status == 425 || status == 429 || status >= 500 {
		return Result{State: "retrying", Code: "destination_retryable_http", HTTPStatus: status}
	}
	return Result{State: "failed", Code: "destination_rejected", HTTPStatus: status}
}

func (f Forwarder) invokeLambda(ctx context.Context, job Job) Result {
	if f.Lambda == nil {
		return Result{State: "failed", Code: "lambda_disabled"}
	}

	arn := lambdaARN.FindStringSubmatch(job.Settings.FunctionARN)
	if len(arn) < 3 {
		return Result{State: "failed", Code: "lambda_arn_invalid"}
	}

	client, err := f.Lambda(ctx, arn[2])
	if err != nil {
		return Result{State: "retrying", Code: "lambda_configuration_unavailable"}
	}

	response, err := client.Invoke(ctx, &lambda.InvokeInput{
		FunctionName: aws.String(job.Settings.FunctionARN), Payload: job.Body,
		InvocationType: types.InvocationType(job.Settings.InvocationMode),
	})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return Result{State: "retrying", Code: "destination_timeout"}
		}
		var throttle *types.TooManyRequestsException
		var apiError smithy.APIError
		if !errors.As(err, &throttle) && errors.As(err, &apiError) && apiError.ErrorFault() == smithy.FaultClient {
			return Result{State: "failed", Code: "lambda_rejected"}
		}
		return Result{State: "retrying", Code: "lambda_invoke_unavailable"}
	}

	status := int(response.StatusCode)
	if job.Settings.InvocationMode == "Event" && status == 202 {
		return Result{State: "accepted", HTTPStatus: status}
	}

	if job.Settings.InvocationMode == "RequestResponse" && status == 200 {
		if response.FunctionError != nil {
			return Result{State: "failed", Code: "lambda_function_error", HTTPStatus: status}
		}
		return Result{State: "delivered", HTTPStatus: status}
	}
	return Result{State: "failed", Code: "lambda_unexpected_response", HTTPStatus: status}
}
