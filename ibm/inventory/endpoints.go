package inventory

import (
	"fmt"
	"os"
	"strings"
)

// Environment variables understood by the plugin's service constructors.
//
// They let the whole multi-region chain run against a local fake IBM Cloud
// endpoint (see ibm/fakeibm) without real credentials or network access to
// IBM. IBM_FAKE_ENDPOINT is the single master switch: when set it derives
// per-region VPC/COS paths, the resource-controller base and the IAM token
// URL under one fake server.
const (
	EnvFakeEndpoint          = "IBM_FAKE_ENDPOINT"
	EnvVPCEndpointTemplate   = "IBM_VPC_ENDPOINT_TEMPLATE"
	EnvVPCEndpoint           = "IBM_VPC_ENDPOINT"
	EnvResourceControllerURL = "IBM_RESOURCE_CONTROLLER_ENDPOINT"
	EnvIAMEndpoint           = "IBM_IAM_ENDPOINT"
	EnvIAMTokenURL           = "IBM_IAM_TOKEN_URL"
	EnvCOSEndpointTemplate   = "IBM_COS_ENDPOINT_TEMPLATE"
	EnvCOSEndpoint           = "IBM_COS_ENDPOINT"
	EnvRetryMaxAttempts      = "IBM_RETRY_MAX_ATTEMPTS"
	EnvRetryBaseDelayMS      = "IBM_RETRY_BASE_DELAY_MS"
	EnvRetryMaxDelayMS       = "IBM_RETRY_MAX_DELAY_MS"
)

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func fakeBase() string {
	return strings.TrimRight(strings.TrimSpace(os.Getenv(EnvFakeEndpoint)), "/")
}

// VPCEndpoint returns the VPC service base URL for region. Production uses
// https://<region>.iaas.cloud.ibm.com/v1; tests override via the env knobs.
// The returned URL is region-specific in every override mode, which is the
// key invariant behind correct region attribution.
func VPCEndpoint(region string) string {
	if base := fakeBase(); base != "" {
		return fmt.Sprintf("%s/vpc/%s/v1", base, region)
	}
	if tpl := strings.TrimSpace(os.Getenv(EnvVPCEndpointTemplate)); tpl != "" {
		return strings.ReplaceAll(tpl, "{region}", region)
	}
	if ep := strings.TrimSpace(os.Getenv(EnvVPCEndpoint)); ep != "" {
		return ep
	}
	return fmt.Sprintf("https://%s.iaas.cloud.ibm.com/v1", region)
}

// ResourceControllerEndpoint returns the resource-controller base URL. The
// SDK appends /v2/resource_instances.
func ResourceControllerEndpoint() string {
	if base := fakeBase(); base != "" {
		return base
	}
	return envOr(EnvResourceControllerURL, "https://resource-controller.cloud.ibm.com")
}

// IAMTokenURL returns the IAM token endpoint used by both the go-sdk-core
// authenticators and the IBM COS IAM credentials provider.
func IAMTokenURL() string {
	if u := strings.TrimSpace(os.Getenv(EnvIAMTokenURL)); u != "" {
		return u
	}
	if e := strings.TrimSpace(os.Getenv(EnvIAMEndpoint)); e != "" {
		return strings.TrimRight(e, "/") + "/identity/token"
	}
	if base := fakeBase(); base != "" {
		return base + "/identity/token"
	}
	return "https://iam.cloud.ibm.com/identity/token"
}

// COSEndpoint returns the S3-compatible endpoint for region. Production uses
// the scheme-less host the IBM COS SDK expects; override modes may include
// an http:// base and a {region} template (or the fake's /cos/<region>
// path prefix).
func COSEndpoint(region string) string {
	if base := fakeBase(); base != "" {
		return fmt.Sprintf("%s/cos/%s", base, region)
	}
	if tpl := strings.TrimSpace(os.Getenv(EnvCOSEndpointTemplate)); tpl != "" {
		return strings.ReplaceAll(tpl, "{region}", region)
	}
	if ep := strings.TrimSpace(os.Getenv(EnvCOSEndpoint)); ep != "" {
		return ep
	}
	return fmt.Sprintf("s3.%s.cloud-object-storage.appdomain.cloud", region)
}
