package ibm

import (
	"context"
	"fmt"

	"github.com/IBM/go-sdk-core/v5/core"
	"github.com/IBM/ibm-cos-sdk-go/aws"
	"github.com/IBM/ibm-cos-sdk-go/aws/credentials/ibmiam"
	"github.com/IBM/ibm-cos-sdk-go/aws/session"
	"github.com/IBM/ibm-cos-sdk-go/service/s3"
	kp "github.com/IBM/keyprotect-go-client"
	"github.com/IBM/networking-go-sdk/dnsrecordsv1"
	"github.com/IBM/networking-go-sdk/globalloadbalancerv1"
	"github.com/IBM/networking-go-sdk/zonessettingsv1"
	"github.com/IBM/networking-go-sdk/zonesv1"
	"github.com/IBM/platform-services-go-sdk/globaltaggingv1"
	"github.com/IBM/platform-services-go-sdk/iamaccessgroupsv2"
	"github.com/IBM/platform-services-go-sdk/iamidentityv1"
	"github.com/IBM/platform-services-go-sdk/iampolicymanagementv1"
	"github.com/IBM/platform-services-go-sdk/resourcecontrollerv2"
	"github.com/IBM/platform-services-go-sdk/resourcemanagerv2"
	"github.com/IBM/vpc-go-sdk/vpcv1"
	"github.com/turbot/steampipe-plugin-ibm/ibm/inventory"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// kmsService return the service for IBM KMS service
func kmsService(ctx context.Context, d *plugin.QueryData) (*kp.Client, error) {
	region := d.EqualsQualString("region")

	// Load connection from cache, which preserves throttling protection etc
	cacheKey := "ibm_kms"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if cached, ok := cachedData.(*kp.Client); ok {
			return cached, nil
		}
		plugin.Logger(ctx).Warn("connection cache type mismatch; discarding entry", "cache_key", cacheKey, "expected", "*kp.Client", "actual", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}

	// Create region endpoint
	endpoint := fmt.Sprintf("https://%s.kms.cloud.ibm.com", region)
	apiKey, err := configApiKey(ctx, d)
	if err != nil {
		return nil, err
	}
	opts := kp.ClientConfig{
		BaseURL:  endpoint,
		APIKey:   apiKey,
		TokenURL: kp.DefaultTokenURL,
	}
	service, err := kp.New(opts, kp.DefaultTransport())
	if err != nil {
		return nil, err
	}
	// Save to cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, service)
	return service, nil
}

// vpcService returns the service for IBM VPC Infrastructure service.
//
// The cache key is the fully resolved, region-specific endpoint, so two
// regions can never share a client (the historical key was the endpoint too,
// but the endpoint is now resolved through inventory.VPCEndpoint which also
// supports a local fake endpoint per region). The cached value is accessed via
// the type-safe cachedService helper: a wrong-typed cache entry is discarded
// instead of panicking.
func vpcService(ctx context.Context, d *plugin.QueryData, region string) (*vpcv1.VpcV1, error) {
	if region == "" {
		return nil, fmt.Errorf("region must be passed to vpcService")
	}

	endpoint := inventory.VPCEndpoint(region)
	// Prefix the key with the service name so the VPC client can never collide
	// with another service cached under a similar URL.
	cacheKey := "vpc:" + endpoint

	return cachedService[*vpcv1.VpcV1](ctx, d, cacheKey, func(ctx context.Context) (*vpcv1.VpcV1, error) {
		// Fetch API key from config/env.
		apiKey, err := configApiKey(ctx, d)
		if err != nil {
			return nil, err
		}

		// Instantiate the service with an API key based IAM authenticator.
		// The token URL is overridable (IBM_IAM_TOKEN_URL / IBM_FAKE_ENDPOINT)
		// so the chain can be exercised against a local fake IAM endpoint.
		service, err := vpcv1.NewVpcV1(&vpcv1.VpcV1Options{
			URL: endpoint,
			Authenticator: &core.IamAuthenticator{
				ApiKey: apiKey,
				URL:    inventory.IAMTokenURL(),
			},
		})
		if err != nil {
			return nil, err
		}
		return service, nil
	})
}

// cisZoneService returns the service for IBM CIS Zone service
func cisZoneService(ctx context.Context, d *plugin.QueryData) (*zonesv1.ZonesV1, error) {
	serviceInstanceID := "crn:v1:bluemix:public:internet-svcs:global:a/76aa4877fab6436db86f121f62faf221:3e5dc1e0-3aea-4699-986e-e3b8f117c51d::"
	endpoint := "https://api.cis.cloud.ibm.com"

	cacheKey := "cisZone"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if cached, ok := cachedData.(*zonesv1.ZonesV1); ok {
			return cached, nil
		}
		plugin.Logger(ctx).Warn("connection cache type mismatch; discarding entry", "cache_key", cacheKey, "expected", "*zonesv1.ZonesV1", "actual", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}

	// Fetch API key from config
	apiKey, err := configApiKey(ctx, d)
	if err != nil {
		return nil, err
	}
	// Instantiate the service with an API key based IAM authenticator
	service, err := zonesv1.NewZonesV1(&zonesv1.ZonesV1Options{
		Crn: &serviceInstanceID,
		URL: endpoint,
		Authenticator: &core.IamAuthenticator{
			ApiKey: apiKey,
		},
	})
	if err != nil {
		return nil, err
	}

	// Save to cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, service)

	return service, nil
}

// cisZoneSettingService returns the service for IBM CIS Zone Setting service
func cisZoneSettingService(ctx context.Context, d *plugin.QueryData, zoneId string) (*zonessettingsv1.ZonesSettingsV1, error) {
	serviceInstanceID := "crn:v1:bluemix:public:internet-svcs:global:a/76aa4877fab6436db86f121f62faf221:3e5dc1e0-3aea-4699-986e-e3b8f117c51d::"
	endpoint := "https://api.cis.cloud.ibm.com"

	cacheKey := "cisZoneSetting"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if cached, ok := cachedData.(*zonessettingsv1.ZonesSettingsV1); ok {
			return cached, nil
		}
		plugin.Logger(ctx).Warn("connection cache type mismatch; discarding entry", "cache_key", cacheKey, "expected", "*zonessettingsv1.ZonesSettingsV1", "actual", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}

	// Fetch API key from config
	apiKey, err := configApiKey(ctx, d)
	if err != nil {
		return nil, err
	}
	// Instantiate the service with an API key based IAM authenticator
	service, err := zonessettingsv1.NewZonesSettingsV1(&zonessettingsv1.ZonesSettingsV1Options{
		Crn:            &serviceInstanceID,
		ZoneIdentifier: &zoneId,
		URL:            endpoint,
		Authenticator: &core.IamAuthenticator{
			ApiKey: apiKey,
		},
	})
	if err != nil {
		plugin.Logger(ctx).Error("getTlsMinimumVersion", "zoneId", zoneId)
		return nil, err
	}

	// Save to cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, service)

	return service, nil
}

// cisGlobalLoadBalancerService returns the service for IBM CIS Global Load Balancer service
func cisGlobalLoadBalancerService(ctx context.Context, d *plugin.QueryData, zoneId string) (*globalloadbalancerv1.GlobalLoadBalancerV1, error) {
	serviceInstanceID := "crn:v1:bluemix:public:internet-svcs:global:a/76aa4877fab6436db86f121f62faf221:3e5dc1e0-3aea-4699-986e-e3b8f117c51d::"
	endpoint := "https://api.cis.cloud.ibm.com"

	cacheKey := "cisGlobalLoadBalancer"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if cached, ok := cachedData.(*globalloadbalancerv1.GlobalLoadBalancerV1); ok {
			return cached, nil
		}
		plugin.Logger(ctx).Warn("connection cache type mismatch; discarding entry", "cache_key", cacheKey, "expected", "*globalloadbalancerv1.GlobalLoadBalancerV1", "actual", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}

	// Fetch API key from config
	apiKey, err := configApiKey(ctx, d)
	if err != nil {
		return nil, err
	}
	// Instantiate the service with an API key based IAM authenticator
	service, err := globalloadbalancerv1.NewGlobalLoadBalancerV1(&globalloadbalancerv1.GlobalLoadBalancerV1Options{
		Crn:            &serviceInstanceID,
		ZoneIdentifier: &zoneId,
		URL:            endpoint,
		Authenticator: &core.IamAuthenticator{
			ApiKey: apiKey,
		},
	})
	if err != nil {
		return nil, err
	}

	// Save to cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, service)

	return service, nil
}

// cisGlobalLoadBalancerService returns the service for IBM CIS DNS service
func cisDnsRecordService(ctx context.Context, d *plugin.QueryData, zoneId string) (*dnsrecordsv1.DnsRecordsV1, error) {
	serviceInstanceID := "crn:v1:bluemix:public:internet-svcs:global:a/76aa4877fab6436db86f121f62faf221:3e5dc1e0-3aea-4699-986e-e3b8f117c51d::"
	endpoint := "https://api.cis.cloud.ibm.com"

	cacheKey := "cisDnsRecord"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if cached, ok := cachedData.(*dnsrecordsv1.DnsRecordsV1); ok {
			return cached, nil
		}
		plugin.Logger(ctx).Warn("connection cache type mismatch; discarding entry", "cache_key", cacheKey, "expected", "*dnsrecordsv1.DnsRecordsV1", "actual", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}

	// Fetch API key from config
	apiKey, err := configApiKey(ctx, d)
	if err != nil {
		return nil, err
	}
	// Instantiate the service with an API key based IAM authenticator
	service, err := dnsrecordsv1.NewDnsRecordsV1(&dnsrecordsv1.DnsRecordsV1Options{
		Crn:            &serviceInstanceID,
		ZoneIdentifier: &zoneId,
		URL:            endpoint,
		Authenticator: &core.IamAuthenticator{
			ApiKey: apiKey,
		},
	})
	if err != nil {
		return nil, err
	}

	// Save to cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, service)

	return service, nil
}

func iamService(ctx context.Context, d *plugin.QueryData) (*iamidentityv1.IamIdentityV1, error) {
	cacheKey := "ibm_iam"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if cached, ok := cachedData.(*iamidentityv1.IamIdentityV1); ok {
			return cached, nil
		}
		plugin.Logger(ctx).Warn("connection cache type mismatch; discarding entry", "cache_key", cacheKey, "expected", "*iamidentityv1.IamIdentityV1", "actual", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}
	apiKey, err := configApiKey(ctx, d)
	if err != nil {
		return nil, err
	}
	serviceClientOptions := &iamidentityv1.IamIdentityV1Options{Authenticator: &core.IamAuthenticator{
		ApiKey: apiKey,
	}}
	// Instantiate the service with an API key based IAM authenticator
	service, err := iamidentityv1.NewIamIdentityV1UsingExternalConfig(serviceClientOptions)
	if err != nil {
		return nil, err
	}
	// Save to cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, service)
	return service, nil
}

func iamAccessGroupService(ctx context.Context, d *plugin.QueryData) (*iamaccessgroupsv2.IamAccessGroupsV2, error) {
	cacheKey := "ibm_access_group"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if cached, ok := cachedData.(*iamaccessgroupsv2.IamAccessGroupsV2); ok {
			return cached, nil
		}
		plugin.Logger(ctx).Warn("connection cache type mismatch; discarding entry", "cache_key", cacheKey, "expected", "*iamaccessgroupsv2.IamAccessGroupsV2", "actual", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}
	apiKey, err := configApiKey(ctx, d)
	if err != nil {
		return nil, err
	}
	serviceClientOptions := &iamaccessgroupsv2.IamAccessGroupsV2Options{Authenticator: &core.IamAuthenticator{
		ApiKey: apiKey,
	}}
	service, err := iamaccessgroupsv2.NewIamAccessGroupsV2UsingExternalConfig(serviceClientOptions)
	if err != nil {
		return nil, err
	}
	// Save to cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, service)
	return service, nil
}

func iamPolicyManagementService(ctx context.Context, d *plugin.QueryData) (*iampolicymanagementv1.IamPolicyManagementV1, error) {
	cacheKey := "ibm_user_policy"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if cached, ok := cachedData.(*iampolicymanagementv1.IamPolicyManagementV1); ok {
			return cached, nil
		}
		plugin.Logger(ctx).Warn("connection cache type mismatch; discarding entry", "cache_key", cacheKey, "expected", "*iampolicymanagementv1.IamPolicyManagementV1", "actual", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}
	apiKey, err := configApiKey(ctx, d)
	if err != nil {
		return nil, err
	}
	serviceClientOptions := &iampolicymanagementv1.IamPolicyManagementV1Options{Authenticator: &core.IamAuthenticator{
		ApiKey: apiKey,
	}}
	service, err := iampolicymanagementv1.NewIamPolicyManagementV1UsingExternalConfig(serviceClientOptions)
	if err != nil {
		return nil, err
	}
	// Save to cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, service)
	return service, nil
}

func tagService(ctx context.Context, d *plugin.QueryData) (*globaltaggingv1.GlobalTaggingV1, error) {
	cacheKey := "ibm_global_tagging"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if cached, ok := cachedData.(*globaltaggingv1.GlobalTaggingV1); ok {
			return cached, nil
		}
		plugin.Logger(ctx).Warn("connection cache type mismatch; discarding entry", "cache_key", cacheKey, "expected", "*globaltaggingv1.GlobalTaggingV1", "actual", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}
	apiKey, err := configApiKey(ctx, d)
	if err != nil {
		return nil, err
	}
	opts := &globaltaggingv1.GlobalTaggingV1Options{
		Authenticator: &core.IamAuthenticator{
			ApiKey: apiKey,
		},
	}
	service, err := globaltaggingv1.NewGlobalTaggingV1(opts)
	if err != nil {
		return nil, err
	}
	// Save to cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, service)
	return service, nil
}

func resourceControllerService(ctx context.Context, d *plugin.QueryData) (*resourcecontrollerv2.ResourceControllerV2, error) {
	cacheKey := "resource_controller"
	return cachedService[*resourcecontrollerv2.ResourceControllerV2](ctx, d, cacheKey, func(ctx context.Context) (*resourcecontrollerv2.ResourceControllerV2, error) {
		apiKey, err := configApiKey(ctx, d)
		if err != nil {
			return nil, err
		}
		opts := &resourcecontrollerv2.ResourceControllerV2Options{
			URL: inventory.ResourceControllerEndpoint(),
			Authenticator: &core.IamAuthenticator{
				ApiKey: apiKey,
				URL:    inventory.IAMTokenURL(),
			},
		}
		return resourcecontrollerv2.NewResourceControllerV2(opts)
	})
}

func resourceManagerService(ctx context.Context, d *plugin.QueryData) (*resourcemanagerv2.ResourceManagerV2, error) {
	cacheKey := "ibm_resource_manager"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		if cached, ok := cachedData.(*resourcemanagerv2.ResourceManagerV2); ok {
			return cached, nil
		}
		plugin.Logger(ctx).Warn("connection cache type mismatch; discarding entry", "cache_key", cacheKey, "expected", "*resourcemanagerv2.ResourceManagerV2", "actual", fmt.Sprintf("%T", cachedData))
		d.ConnectionCache.Delete(ctx, cacheKey)
	}
	apiKey, err := configApiKey(ctx, d)
	if err != nil {
		return nil, err
	}
	opts := &resourcemanagerv2.ResourceManagerV2Options{
		Authenticator: &core.IamAuthenticator{
			ApiKey: apiKey,
		},
	}
	service, err := resourcemanagerv2.NewResourceManagerV2(opts)
	if err != nil {
		return nil, err
	}
	// Save to cache
	_ = d.ConnectionCache.Set(ctx, cacheKey, service)
	return service, nil
}

// cosService returns the region-scoped IBM Cloud Object Storage S3 client.
//
// The region is mandatory and part of the cache key ("cos:<region>"); the
// previous key "ibm_cos"+region could be fed an empty/default region by the
// COS list path, which made every service-instance matrix item share one
// default-region client. Endpoints and the IAM token URL are resolved via
// inventory so the client can target the local fake endpoint in acceptance
// tests. Cache access is type-safe (cachedService) and never panics.
func cosService(ctx context.Context, d *plugin.QueryData, region string) (*s3.S3, error) {
	if region == "" {
		return nil, fmt.Errorf("region must be passed to cosService")
	}

	serviceInstanceID := d.EqualsQualString("instance_crn")
	cacheKey := "cos:" + region

	return cachedService[*s3.S3](ctx, d, cacheKey, func(ctx context.Context) (*s3.S3, error) {
		apiKey, err := configApiKey(ctx, d)
		if err != nil {
			return nil, err
		}
		authEndpoint := inventory.IAMTokenURL()
		serviceEndpoint := inventory.COSEndpoint(region)

		conf := aws.NewConfig().
			WithEndpoint(serviceEndpoint).
			WithCredentials(ibmiam.NewStaticCredentials(aws.NewConfig(),
				authEndpoint, apiKey, serviceInstanceID)).
			WithS3ForcePathStyle(true)

		sess := session.Must(session.NewSession())

		return s3.New(sess, conf), nil
	})
}
