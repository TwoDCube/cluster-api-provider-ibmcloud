/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package managedtools

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/IBM/go-sdk-core/v5/core"
	"github.com/IBM/ibm-cos-sdk-go/aws"
	"github.com/IBM/ibm-cos-sdk-go/aws/awserr"
	"github.com/IBM/ibm-cos-sdk-go/aws/client"
	"github.com/IBM/ibm-cos-sdk-go/aws/corehandlers"
	"github.com/IBM/ibm-cos-sdk-go/aws/credentials"
	"github.com/IBM/ibm-cos-sdk-go/aws/defaults"
	"github.com/IBM/ibm-cos-sdk-go/aws/request"
	"github.com/IBM/ibm-cos-sdk-go/service/s3"
)

// cosService names the Cloud Object Storage client in error messages.
const cosService = "Cloud Object Storage"

// BucketServiceOptions are the explicit inputs of NewBucketService. Nothing is read from the environment.
type BucketServiceOptions struct {
	// InstanceCRN is the CRN of the Cloud Object Storage instance (COSInstanceCRNVariable); every bucket listing sends
	// it as ibm-service-instance-id. Required; see ValidateCOSInstanceCRN.
	InstanceCRN string
	// ListLocation is the location whose endpoint receives the bucket listings, for example the lanes' region "eu-de".
	// Any location will do: IBM returns every bucket of the instance on a list request, "not just the subset that is
	// located in the region of the target endpoint"
	// (https://cloud.ibm.com/docs/cloud-object-storage?topic=cloud-object-storage-sdk-about#sdk-about-extended-list,
	// "Extended bucket listing"). Required.
	ListLocation string
	// EndpointURL returns the base URL of the endpoint of a location. Optional: nil selects IBM's public endpoint,
	// https://s3.<location>.cloud-object-storage.appdomain.cloud
	// (https://cloud.ibm.com/docs/cloud-object-storage?topic=cloud-object-storage-endpoints). The unit tests point it
	// at an httptest server.
	EndpointURL func(location string) string
	// Authenticator signs every request with an IAM token. Required; there is no fallback to the environment.
	Authenticator core.Authenticator
	// HTTPClient sends every request. Required, so that the caller chooses the timeout.
	HTTPClient *http.Client
}

// validate returns one error naming every invalid field of o and the accepted form.
func (o BucketServiceOptions) validate() error {
	errs := []error{ClientOptions{Authenticator: o.Authenticator, HTTPClient: o.HTTPClient}.validate(cosService)}
	if err := ValidateCOSInstanceCRN(o.InstanceCRN); err != nil {
		errs = append(errs, fmt.Errorf("%s client: %w", cosService, err))
	}
	if !cosLocationPattern.MatchString(o.ListLocation) {
		errs = append(errs, fmt.Errorf("%s client: the listing location %q is not a COS location; pass the lanes' "+
			"region, for example eu-de", cosService, o.ListLocation))
	}
	return errors.Join(errs...)
}

// BucketService implements BucketLister on the object storage API of IBM Cloud Object Storage, with the IBM COS SDK
// that CAPIBM's own COS client wraps (pkg/cloud/services/cos). Create it with NewBucketService.
//
// It only lists buckets. IBM deletes a ROKS cluster's registry bucket when the cluster's DELETE asks for it
// (deleteOpenShiftRegistryCOSBucket=true), and the e2e tooling deletes no bucket itself, so it needs no more than the
// Reader role on the instance, which IBM's COS roles give the bucket listing
// (https://cloud.ibm.com/docs/cloud-object-storage?topic=cloud-object-storage-iam-bucket-permissions).
type BucketService struct {
	// instanceCRN identifies the instance in every bucket listing.
	instanceCRN string
	// authenticator signs every request.
	authenticator core.Authenticator
	// svc is the SDK client of the listing location's endpoint.
	svc *s3.S3
}

var _ BucketLister = &BucketService{}

// NewBucketService validates opts and returns the client. It makes no request.
//
// The SDK client is built from explicitClientConfig rather than from an SDK session, because a session reads AWS_*
// environment variables and the ~/.aws files. Its credentials are the SDK's anonymous credentials, so that neither the
// SDK's IAM signer nor its HMAC signer signs a request; signWithAuthenticator, a Sign handler, adds the bearer token of
// the caller's authenticator instead. Retries are off (MaxRetries 0): the lane's wait lists again itself. Path-style
// addressing keeps bucket names out of the host name, as CAPIBM's own COS client does.
//
// Parameters:
//   - opts are the instance CRN, the listing location, the optional endpoint function, the authenticator and the HTTP
//     client; see BucketServiceOptions.
func NewBucketService(opts BucketServiceOptions) (*BucketService, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	endpointURL := opts.EndpointURL
	if endpointURL == nil {
		endpointURL = publicCOSEndpoint
	}
	s := &BucketService{instanceCRN: opts.InstanceCRN, authenticator: opts.Authenticator}
	endpoint := endpointURL(opts.ListLocation)
	handlers := defaults.Handlers()
	// The handler appends AWS_EXECUTION_ENV to the User-Agent, the only environment read left in the default handlers.
	handlers.Build.Remove(corehandlers.AddHostExecEnvUserAgentHander)
	// A session adds the parameter validation to the default handlers; without a session it is added here.
	handlers.Validate.PushBackNamed(corehandlers.ValidateParametersHandler)
	provider := explicitClientConfig{config: client.Config{
		Config: &aws.Config{
			Region:           aws.String(opts.ListLocation),
			Endpoint:         aws.String(endpoint),
			HTTPClient:       opts.HTTPClient,
			MaxRetries:       aws.Int(0),
			S3ForcePathStyle: aws.Bool(true),
		},
		Handlers:      handlers,
		Endpoint:      endpoint,
		SigningRegion: opts.ListLocation,
		SigningName:   s3.ServiceName,
	}}
	// The credentials are passed to New, not only in the provider's configuration: s3.New reads IBM credentials from
	// the environment to check them for conflicts unless one of its configurations sets credentials.
	s.svc = s3.New(provider, &aws.Config{Credentials: credentials.AnonymousCredentials})
	s.svc.Handlers.Build.PushBackNamed(request.NamedHandler{
		Name: "managedtools.UserAgent",
		Fn:   request.MakeAddToUserAgentFreeFormHandler(DefaultUserAgent),
	})
	s.svc.Handlers.Sign.PushBackNamed(request.NamedHandler{
		Name: "managedtools.SignWithAuthenticator",
		Fn:   s.signWithAuthenticator,
	})
	return s, nil
}

// publicCOSEndpoint returns the URL of IBM's public endpoint of a location.
//
// Parameters:
//   - location is a COS location, for example "us-south", "us" or "ams03".
func publicCOSEndpoint(location string) string {
	return "https://s3." + location + ".cloud-object-storage.appdomain.cloud"
}

// ListBuckets implements BucketLister with the extended bucket listing (GET /?extended), which returns each bucket's
// LocationConstraint, and follows every page.
func (s *BucketService) ListBuckets(ctx context.Context) ([]Bucket, error) {
	var buckets []Bucket
	input := &s3.ListBucketsExtendedInput{IBMServiceInstanceId: aws.String(s.instanceCRN)}
	err := s.svc.ListBucketsExtendedPagesWithContext(ctx, input, func(page *s3.ListBucketsExtendedOutput, _ bool) bool {
		for _, b := range page.Buckets {
			buckets = append(buckets, Bucket{
				Name:               aws.StringValue(b.Name),
				LocationConstraint: aws.StringValue(b.LocationConstraint),
				Created:            aws.TimeValue(b.CreationDate),
			})
		}
		return true
	})
	if err != nil {
		return nil, newCOSError("ListBuckets", err)
	}
	return buckets, nil
}

// signWithAuthenticator is the Sign handler of every request: it adds the Authorization header of the caller's
// authenticator (for an IAM authenticator, "Bearer <IAM token>", fetched or refreshed as needed).
//
// Parameters:
//   - r is the SDK request being signed.
func (s *BucketService) signWithAuthenticator(r *request.Request) {
	if err := s.authenticator.Authenticate(r.HTTPRequest); err != nil {
		r.Error = fmt.Errorf("%s client: authenticating the request: %w", cosService, err)
	}
}

// explicitClientConfig is the client.ConfigProvider the COS client is built from: it hands the SDK client exactly the
// configuration built in NewBucketService, with the configurations passed to s3.New merged into a copy.
type explicitClientConfig struct {
	// config is the client configuration.
	config client.Config
}

// ClientConfig implements client.ConfigProvider.
//
// Parameters:
//   - serviceName is the SDK's service name; the configuration is for the object storage API only, so it is ignored.
//   - cfgs are merged into a copy of the configuration.
func (p explicitClientConfig) ClientConfig(_ string, cfgs ...*aws.Config) client.Config {
	config := p.config
	config.Config = p.config.Config.Copy(cfgs...)
	config.Handlers = p.config.Handlers.Copy()
	return config
}

// newCOSError turns an SDK error into an APIError: for an answer, its status code and IBM's error code and message;
// for a request that got no answer (transport error, timeout, cancellation), status 0 and the SDK's text. Never the
// request itself, so that no token reaches a log. Any other error (for example one of signWithAuthenticator) is
// returned wrapped, with the operation's name.
//
// Parameters:
//   - operation names the call, for example "ListBuckets".
//   - err is the SDK's error; it must not be nil.
func newCOSError(operation string, err error) error {
	var failure awserr.RequestFailure
	if errors.As(err, &failure) {
		return &APIError{Operation: operation, StatusCode: failure.StatusCode(),
			Message: failure.Code() + ": " + failure.Message()}
	}
	var sdkErr awserr.Error
	if errors.As(err, &sdkErr) {
		switch sdkErr.Code() {
		case request.ErrCodeRequestError, request.ErrCodeResponseTimeout, request.CanceledErrorCode:
			return &APIError{Operation: operation, Message: err.Error()}
		}
	}
	return fmt.Errorf("%s: %w", operation, err)
}
