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

package kubernetesservice

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/IBM/go-sdk-core/v5/core"

	. "github.com/onsi/gomega"
)

// apiError returns the APIError of operation op with status and IBM code.
func apiError(op Operation, status int, code string) error {
	return &APIError{Operation: op, StatusCode: status, Code: code}
}

// TestClassify is the classification table, operation by operation.
func TestClassify(t *testing.T) {
	testCases := []struct {
		name     string
		op       Operation
		err      error
		expected ErrorClass
	}{
		{name: "nil error", op: OpGetCluster, err: nil, expected: ClassNone},
		{name: "refused before sending", op: OpCreateCluster, err: invalidRequest(OpCreateCluster, "Name is empty"), expected: ClassBadRequest},
		{name: "IAM rejected the credentials", op: OpGetCluster, err: fmt.Errorf("%w: GetCluster", ErrCredentialsRejected), expected: ClassUnauthorized},
		{name: "connection error", op: OpGetCluster, err: errors.New("dial tcp: connection refused"), expected: ClassTransient},
		{name: "timeout", op: OpListVersions, err: fmt.Errorf("kubernetesservice: ListVersions: %w", context.DeadlineExceeded), expected: ClassTransient},
		{name: "wrapped APIError is found", op: OpGetCluster, err: fmt.Errorf("observing: %w", apiError(OpGetCluster, http.StatusNotFound, "")), expected: ClassNotFound},

		{name: "404 on GetCluster", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusNotFound, "G0004"), expected: ClassNotFound},
		{name: "400 without a specific row", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusBadRequest, ""), expected: ClassBadRequest},
		{name: "422", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusUnprocessableEntity, ""), expected: ClassBadRequest},
		{name: "401", op: OpListVersions, err: apiError(OpListVersions, http.StatusUnauthorized, "G0001"), expected: ClassUnauthorized},
		{name: "other 403 on GetCluster", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusForbidden, ""), expected: ClassPermissionDenied},
		{name: "429 without Retry-After", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusTooManyRequests, ""), expected: ClassRateLimited},
		{name: "500", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusInternalServerError, ""), expected: ClassTransient},
		{name: "503", op: OpListVersions, err: apiError(OpListVersions, http.StatusServiceUnavailable, ""), expected: ClassTransient},
		{name: "E0004 is Transient whatever the status", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusBadRequest, "E0004"), expected: ClassTransient},
		{name: "unexpected status", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusTeapot, ""), expected: ClassUnknown},
		{name: "409 on GetCluster has no meaning", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusConflict, ""), expected: ClassUnknown},

		// A wrong X-Auth-Resource-Group (observed on IBM Cloud 2026-11-29): A0022, a 404 that names the resource group, not
		// the cluster or pool, is never NotFound on any operation; A0020 is a 400 like its status says.
		{name: "404 A0022 on GetCluster is PermissionDenied", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusNotFound, "A0022"), expected: ClassPermissionDenied},
		{name: "404 A0022 on CreateCluster is PermissionDenied", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusNotFound, "A0022"), expected: ClassPermissionDenied},
		{name: "400 A0020 on GetCluster is BadRequest", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusBadRequest, "A0020"), expected: ClassBadRequest},
		{name: "404 G0004 on GetCluster stays NotFound", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusNotFound, "G0004"), expected: ClassNotFound},
		{name: "a 5xx with A0022 is still Transient", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusServiceUnavailable, "A0022"), expected: ClassTransient},

		{name: "A0656 on CreateCluster whatever the status", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusBadRequest, "A0656"), expected: ClassInfrastructureKeyNotCreatable},
		{name: "A0656 on CreateCluster with 401", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusUnauthorized, "A0656"), expected: ClassInfrastructureKeyNotCreatable},
		{name: "CreateCluster 403 without code is InfrastructureKeyDenied", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusForbidden, ""), expected: ClassInfrastructureKeyDenied},
		{name: "GetCluster 403 is PermissionDenied not InfrastructureKeyDenied", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusForbidden, ""), expected: ClassPermissionDenied},
		{name: "409 E0007 on CreateCluster", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusConflict, "E0007"), expected: ClassClusterNameExists},
		{name: "400 P4102 on CreateCluster", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusBadRequest, "P4102"), expected: ClassBadRequest},
		{name: "400 E7278 on CreateCluster", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusBadRequest, "E7278"), expected: ClassBadRequest},
		{name: "other 409 on CreateCluster", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusConflict, ""), expected: ClassUnknown},
		{name: "500 on CreateCluster", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusInternalServerError, ""), expected: ClassTransient},

		// The CA rotation calls (observed on IBM Cloud 2026-11-26): Effc1 on the rotate means "replace the workers first",
		// never a terminal BadRequest; it is matched by its code whatever the status.
		{name: "RotateCACertificate 400 Effc1 is WorkersNotReplaced", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusBadRequest, "Effc1"), expected: ClassWorkersNotReplaced},
		{name: "RotateCACertificate Effc1 is matched whatever the status", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusConflict, "Effc1"), expected: ClassWorkersNotReplaced},
		{name: "RotateCACertificate 400 without Effc1 is BadRequest", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusBadRequest, "E9999"), expected: ClassBadRequest},
		{name: "RotateCACertificate 404 G0004 is NotFound", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusNotFound, "G0004"), expected: ClassNotFound},
		{name: "RotateCACertificate 403 is PermissionDenied", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusForbidden, ""), expected: ClassPermissionDenied},
		{name: "RotateCACertificate 500 is Transient", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusInternalServerError, ""), expected: ClassTransient},
		{name: "CreateCA 404 G0004 is NotFound", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusNotFound, "G0004"), expected: ClassNotFound},
		{name: "CreateCA 400 is BadRequest", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusBadRequest, ""), expected: ClassBadRequest},
		// IBM's busy answers to a CA request (the codes observed on updateMaster) are no refusal: IBM took nothing.
		{name: "CreateCA 409 is OperationInProgress", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusConflict, ""), expected: ClassOperationInProgress},
		{name: "CreateCA 400 Ef9cc is ControlPlaneNotDeployed", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusBadRequest, "Ef9cc"), expected: ClassControlPlaneNotDeployed},
		{name: "CreateCA 409 E27fd is CARotationInProgress", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusConflict, "E27fd"), expected: ClassCARotationInProgress},
		{name: "RotateCACertificate 400 Ef9cc is ControlPlaneNotDeployed", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusBadRequest, "Ef9cc"), expected: ClassControlPlaneNotDeployed},
		{name: "RotateCACertificate 409 E27fd is CARotationInProgress", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusConflict, "E27fd"), expected: ClassCARotationInProgress},
		{name: "RotateCACertificate any other 409 is OperationInProgress", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusConflict, "E9999"), expected: ClassOperationInProgress},
		{name: "CreateCA 403 is PermissionDenied", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusForbidden, ""), expected: ClassPermissionDenied},
		{name: "Effc1 on CreateCA has no meaning of its own", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusBadRequest, "Effc1"), expected: ClassBadRequest},
		// IBM's answers to a CA request that meets the rotation in another step (observed on IBM Cloud 2026-11-29, each a
		// 400 that changed nothing): wait and read the status again, never a terminal BadRequest.
		{name: "CreateCA 400 E4474 in create_in_progress is CARotationInProgress", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusBadRequest, "E4474"), expected: ClassCARotationInProgress},
		{name: "CreateCA 400 E1955 in ready_for_rotation is CARotationInProgress", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusBadRequest, "E1955"), expected: ClassCARotationInProgress},
		{name: "CreateCA 400 E0413 in rotating is CARotationInProgress", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusBadRequest, "E0413"), expected: ClassCARotationInProgress},
		{name: "RotateCACertificate 400 E0ade in create_in_progress is CARotationInProgress", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusBadRequest, "E0ade"), expected: ClassCARotationInProgress},
		{name: "RotateCACertificate 400 Ed6a3 in rotating is CARotationInProgress", op: OpRotateCACertificate, err: apiError(OpRotateCACertificate, http.StatusBadRequest, "Ed6a3"), expected: ClassCARotationInProgress},
		{name: "a CA step code is matched whatever the status", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusConflict, "E4474"), expected: ClassCARotationInProgress},
		{name: "a CA step code on another operation is only its status", op: OpUpdateControlPlaneVersion, err: apiError(OpUpdateControlPlaneVersion, http.StatusBadRequest, "E4474"), expected: ClassBadRequest},
		{name: "a 5xx E0004 on a CA request stays Transient", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusInternalServerError, "E0004"), expected: ClassTransient},
		{name: "A0656 on another operation is only its status", op: OpGetCluster, err: apiError(OpGetCluster, http.StatusForbidden, "A0656"), expected: ClassPermissionDenied},

		{name: "409 E0d39 on CreateWorkerPool", op: OpCreateWorkerPool, err: apiError(OpCreateWorkerPool, http.StatusConflict, "E0d39"), expected: ClassPoolNameExists},
		{name: "other 409 on CreateWorkerPool is OperationInProgress", op: OpCreateWorkerPool, err: apiError(OpCreateWorkerPool, http.StatusConflict, "E9999"), expected: ClassOperationInProgress},
		{name: "403 on CreateWorkerPool is PermissionDenied", op: OpCreateWorkerPool, err: apiError(OpCreateWorkerPool, http.StatusForbidden, ""), expected: ClassPermissionDenied},
		{name: "E0d39 on CreateCluster has no pool meaning", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusConflict, "E0d39"), expected: ClassUnknown},
		{name: "404 on ListWorkers", op: OpListWorkers, err: apiError(OpListWorkers, http.StatusNotFound, ""), expected: ClassNotFound},
		{name: "409 on ReplaceWorker has no specific meaning", op: OpReplaceWorker, err: apiError(OpReplaceWorker, http.StatusConflict, ""), expected: ClassUnknown},

		{name: "400 E1437 on RemoveWorkerPool", op: OpRemoveWorkerPool, err: apiError(OpRemoveWorkerPool, http.StatusBadRequest, "E1437"), expected: ClassClusterMinimum},
		{name: "400 E1437 on RemoveWorker", op: OpRemoveWorker, err: apiError(OpRemoveWorker, http.StatusBadRequest, "E1437"), expected: ClassClusterMinimum},
		{
			name:     "documented autoscaled 403 on RemoveWorker",
			op:       OpRemoveWorker,
			err:      &APIError{Operation: OpRemoveWorker, StatusCode: http.StatusForbidden, Description: "Forbidden. The request will not be permitted."},
			expected: ClassAutoscaled,
		},
		{name: "409 on RemoveWorker has no specific meaning", op: OpRemoveWorker, err: apiError(OpRemoveWorker, http.StatusConflict, ""), expected: ClassUnknown},
		{
			name:     "documented autoscaled 403 on RemoveWorkerPool",
			op:       OpRemoveWorkerPool,
			err:      &APIError{Operation: OpRemoveWorkerPool, StatusCode: http.StatusForbidden, Description: "Forbidden. The request will not be permitted."},
			expected: ClassAutoscaled,
		},
		{name: "other 403 on RemoveWorkerPool", op: OpRemoveWorkerPool, err: apiError(OpRemoveWorkerPool, http.StatusForbidden, ""), expected: ClassPermissionDenied},
		{
			name:     "the autoscaled text with another status is not Autoscaled",
			op:       OpRemoveWorkerPool,
			err:      &APIError{Operation: OpRemoveWorkerPool, StatusCode: http.StatusBadRequest, Description: "Forbidden. The request will not be permitted."},
			expected: ClassBadRequest,
		},
		{
			name:     "the autoscaled text on another operation is PermissionDenied",
			op:       OpCreateWorkerPool,
			err:      &APIError{Operation: OpCreateWorkerPool, StatusCode: http.StatusForbidden, Description: "Forbidden. The request will not be permitted."},
			expected: ClassPermissionDenied,
		},
		{name: "E1437 on CreateCluster is only its status", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusBadRequest, "E1437"), expected: ClassBadRequest},

		{name: "400 E1437 on ResizeWorkerPool", op: OpResizeWorkerPool, err: apiError(OpResizeWorkerPool, http.StatusBadRequest, "E1437"), expected: ClassClusterMinimum},
		{
			name:     "documented autoscaled 403 on ResizeWorkerPool",
			op:       OpResizeWorkerPool,
			err:      &APIError{Operation: OpResizeWorkerPool, StatusCode: http.StatusForbidden, Description: "Forbidden. The request will not be permitted."},
			expected: ClassAutoscaled,
		},
		{name: "429 on ResizeWorkerPool", op: OpResizeWorkerPool, err: apiError(OpResizeWorkerPool, http.StatusTooManyRequests, ""), expected: ClassRateLimited},
		{name: "403 on SetWorkerPoolOperatingSystem is OperatingSystemChangeRefused", op: OpSetWorkerPoolOperatingSystem,
			err: apiError(OpSetWorkerPoolOperatingSystem, http.StatusForbidden, ""), expected: ClassOperatingSystemChangeRefused},
		{name: "400 on SetWorkerPoolOperatingSystem is BadRequest", op: OpSetWorkerPoolOperatingSystem,
			err: apiError(OpSetWorkerPoolOperatingSystem, http.StatusBadRequest, "E0001"), expected: ClassBadRequest},
		{name: "404 on SetWorkerPoolOperatingSystem is NotFound", op: OpSetWorkerPoolOperatingSystem,
			err: apiError(OpSetWorkerPoolOperatingSystem, http.StatusNotFound, "G0004"), expected: ClassNotFound},
		{name: "400 Ef9cc on SetWorkerPoolOperatingSystem is ControlPlaneNotDeployed, not a refusal of the operating system",
			op: OpSetWorkerPoolOperatingSystem, err: apiError(OpSetWorkerPoolOperatingSystem, http.StatusBadRequest, "Ef9cc"),
			expected: ClassControlPlaneNotDeployed},
		{name: "E27fd on SetWorkerPoolOperatingSystem is CARotationInProgress, whatever the status",
			op: OpSetWorkerPoolOperatingSystem, err: apiError(OpSetWorkerPoolOperatingSystem, http.StatusConflict, "E27fd"),
			expected: ClassCARotationInProgress},
		{name: "a 403 E27fd on SetWorkerPoolOperatingSystem is CARotationInProgress, not OperatingSystemChangeRefused",
			op: OpSetWorkerPoolOperatingSystem, err: apiError(OpSetWorkerPoolOperatingSystem, http.StatusForbidden, "E27fd"),
			expected: ClassCARotationInProgress},
		{name: "403 on ResizeWorkerPool is still PermissionDenied", op: OpResizeWorkerPool,
			err: apiError(OpResizeWorkerPool, http.StatusForbidden, ""), expected: ClassPermissionDenied},

		{name: "UpdateControlPlaneVersion 409 is VersionUpdateAlreadyRequested", op: OpUpdateControlPlaneVersion, err: apiError(OpUpdateControlPlaneVersion, http.StatusConflict, ""), expected: ClassVersionUpdateAlreadyRequested},
		{name: "UpdateControlPlaneVersion 409 E27fd is CARotationInProgress", op: OpUpdateControlPlaneVersion, err: apiError(OpUpdateControlPlaneVersion, http.StatusConflict, "E27fd"), expected: ClassCARotationInProgress},
		{name: "UpdateControlPlaneVersion 400 Ef9cc is ControlPlaneNotDeployed", op: OpUpdateControlPlaneVersion, err: apiError(OpUpdateControlPlaneVersion, http.StatusBadRequest, "Ef9cc"), expected: ClassControlPlaneNotDeployed},
		// IBM's answer while an update it accepted is pending (observed on IBM Cloud 2026-11-29 with 409).
		{name: "UpdateControlPlaneVersion 409 E0118 is VersionUpdateAlreadyRequested", op: OpUpdateControlPlaneVersion, err: apiError(OpUpdateControlPlaneVersion, http.StatusConflict, "E0118"), expected: ClassVersionUpdateAlreadyRequested},
		{name: "UpdateControlPlaneVersion E0118 is matched whatever the status", op: OpUpdateControlPlaneVersion, err: apiError(OpUpdateControlPlaneVersion, http.StatusBadRequest, "E0118"), expected: ClassVersionUpdateAlreadyRequested},
		{name: "E0118 on another operation is only its status", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusBadRequest, "E0118"), expected: ClassBadRequest},
		// A0022 on every other operation (observed on IBM Cloud 2026-11-29 for getWorkers, getWorkerPools, getKubeconfig and
		// getClusters): never a missing cluster, pool or worker, which the pool, removal and delete paths would act on.
		{name: "404 A0022 on ListWorkerPools is PermissionDenied", op: OpListWorkerPools, err: apiError(OpListWorkerPools, http.StatusNotFound, "A0022"), expected: ClassPermissionDenied},
		{name: "404 A0022 on ListWorkers is PermissionDenied", op: OpListWorkers, err: apiError(OpListWorkers, http.StatusNotFound, "A0022"), expected: ClassPermissionDenied},
		{name: "404 A0022 on GetAdminKubeconfig is PermissionDenied", op: OpGetAdminKubeconfig, err: apiError(OpGetAdminKubeconfig, http.StatusNotFound, "A0022"), expected: ClassPermissionDenied},
		{name: "404 A0022 on RemoveWorkerPool is PermissionDenied, never a pool that is gone", op: OpRemoveWorkerPool, err: apiError(OpRemoveWorkerPool, http.StatusNotFound, "A0022"), expected: ClassPermissionDenied},
		{name: "404 A0022 on RemoveWorker is PermissionDenied, never a worker that is gone", op: OpRemoveWorker, err: apiError(OpRemoveWorker, http.StatusNotFound, "A0022"), expected: ClassPermissionDenied},
		{name: "404 A0022 on DeleteCluster is PermissionDenied", op: OpDeleteCluster, err: apiError(OpDeleteCluster, http.StatusNotFound, "A0022"), expected: ClassPermissionDenied},
		{name: "404 A0022 on CreateCA is PermissionDenied", op: OpCreateCA, err: apiError(OpCreateCA, http.StatusNotFound, "A0022"), expected: ClassPermissionDenied},
		{name: "404 A0022 on UpdateControlPlaneVersion is PermissionDenied", op: OpUpdateControlPlaneVersion, err: apiError(OpUpdateControlPlaneVersion, http.StatusNotFound, "A0022"), expected: ClassPermissionDenied},
		{name: "404 A0006 stays NotFound", op: OpListWorkerPools, err: apiError(OpListWorkerPools, http.StatusNotFound, "A0006"), expected: ClassNotFound},
		{name: "E27fd on another operation has no meaning", op: OpReplaceWorker, err: apiError(OpReplaceWorker, http.StatusConflict, "E27fd"), expected: ClassUnknown},
		// An UpdateControlPlaneVersion 403 is PermissionDenied unless its code is a recorded version-skip code (none
		// observed yet); TestClassifyUpdateControlPlaneVersion shows where such a code maps.
		{name: "UpdateControlPlaneVersion 403 without code is PermissionDenied", op: OpUpdateControlPlaneVersion, err: apiError(OpUpdateControlPlaneVersion, http.StatusForbidden, ""), expected: ClassPermissionDenied},
		{
			name:     "UpdateControlPlaneVersion 403 naming a version skip only in its description is PermissionDenied",
			op:       OpUpdateControlPlaneVersion,
			err:      &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusForbidden, Description: "The master is more than two versions behind the targeted version."},
			expected: ClassPermissionDenied,
		},
		{name: "UpdateControlPlaneVersion 403 with a code that is not recorded is PermissionDenied", op: OpUpdateControlPlaneVersion, err: apiError(OpUpdateControlPlaneVersion, http.StatusForbidden, "E9999"), expected: ClassPermissionDenied},
		{name: "UpdateControlPlaneVersion 404 is NotFound", op: OpUpdateControlPlaneVersion, err: apiError(OpUpdateControlPlaneVersion, http.StatusNotFound, ""), expected: ClassNotFound},
		{name: "409 on CreateCluster is not VersionUpdateAlreadyRequested", op: OpCreateCluster, err: apiError(OpCreateCluster, http.StatusConflict, ""), expected: ClassUnknown},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(Classify(tc.op, tc.err)).To(Equal(tc.expected))
		})
	}
}

// TestClassifyUpdateControlPlaneVersion shows the UpdateControlPlaneVersion rows with a version-skip code list passed
// in, because IBM's code has not been observed yet. The rows that return ClassUnknown are left to the status rows,
// which make a 403 ClassPermissionDenied (TestClassify).
func TestClassifyUpdateControlPlaneVersion(t *testing.T) {
	// recordedSkipCode stands for a version-skip code once one is observed; it is not an IBM code.
	const recordedSkipCode = "Exxxx"
	testCases := []struct {
		name      string
		apiErr    *APIError
		skipCodes []string
		expected  ErrorClass
	}{
		{
			name:      "403 with a recorded version-skip code is VersionSkipNotAllowed",
			apiErr:    &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusForbidden, Code: recordedSkipCode},
			skipCodes: []string{recordedSkipCode},
			expected:  ClassVersionSkipNotAllowed,
		},
		{
			name:      "403 with the same code but no recorded codes is left to the status rows",
			apiErr:    &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusForbidden, Code: recordedSkipCode},
			skipCodes: nil,
			expected:  ClassUnknown,
		},
		{
			name:      "403 with another code is left to the status rows",
			apiErr:    &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusForbidden, Code: "E9999"},
			skipCodes: []string{recordedSkipCode},
			expected:  ClassUnknown,
		},
		{
			name: "403 naming a version skip only in its description is left to the status rows",
			apiErr: &APIError{
				Operation:   OpUpdateControlPlaneVersion,
				StatusCode:  http.StatusForbidden,
				Description: "The master is more than two versions behind the targeted version.",
			},
			skipCodes: []string{recordedSkipCode},
			expected:  ClassUnknown,
		},
		{
			name:      "403 without code is left to the status rows even if an empty code is listed",
			apiErr:    &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusForbidden},
			skipCodes: []string{""},
			expected:  ClassUnknown,
		},
		{
			name:      "the recorded code with another status is left to the status rows",
			apiErr:    &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusBadRequest, Code: recordedSkipCode},
			skipCodes: []string{recordedSkipCode},
			expected:  ClassUnknown,
		},
		{
			name:      "409 with any code but E27fd is VersionUpdateAlreadyRequested",
			apiErr:    &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusConflict, Code: recordedSkipCode},
			skipCodes: []string{recordedSkipCode},
			expected:  ClassVersionUpdateAlreadyRequested,
		},
		// The two codes observed on IBM Cloud 2026-11-26 during a CA rotation; IBM took nothing with either.
		{
			name:     "409 E27fd is a CA rotation in progress, not an update already requested",
			apiErr:   &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusConflict, Code: "E27fd"},
			expected: ClassCARotationInProgress,
		},
		{
			name:     "E27fd is matched by its code whatever the status",
			apiErr:   &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusBadRequest, Code: "E27fd"},
			expected: ClassCARotationInProgress,
		},
		{
			name:     "400 Ef9cc is a control plane that is not deployed",
			apiErr:   &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusBadRequest, Code: "Ef9cc"},
			expected: ClassControlPlaneNotDeployed,
		},
		{
			name:     "a 400 with another code is left to the status rows",
			apiErr:   &APIError{Operation: OpUpdateControlPlaneVersion, StatusCode: http.StatusBadRequest, Code: "E9999"},
			expected: ClassUnknown,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(classifyUpdateControlPlaneVersion(tc.apiErr, tc.skipCodes)).To(Equal(tc.expected))
		})
	}

	// Classify must pass the package's list: every code recorded there maps to VersionSkipNotAllowed end to end. The
	// loop is empty until a code is recorded.
	t.Run("every recorded version-skip code reaches Classify", func(t *testing.T) {
		g := NewWithT(t)
		for _, code := range versionSkipRefusalCodes {
			g.Expect(Classify(OpUpdateControlPlaneVersion, apiError(OpUpdateControlPlaneVersion, http.StatusForbidden, code))).To(Equal(ClassVersionSkipNotAllowed), "code %s", code)
		}
	})
}

func TestAPIErrorError(t *testing.T) {
	testCases := []struct {
		name     string
		err      APIError
		expected string
	}{
		{
			name:     "all fields",
			err:      APIError{Operation: OpCreateCluster, StatusCode: 409, Code: "E0007", Description: "The cluster name is already in use.", IncidentID: "abc"},
			expected: "IBM Cloud Kubernetes Service CreateCluster failed with HTTP 409 (code E0007): The cluster name is already in use. [incident abc]",
		},
		{
			name:     "status only",
			err:      APIError{Operation: OpGetCluster, StatusCode: 503},
			expected: "IBM Cloud Kubernetes Service GetCluster failed with HTTP 503",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(tc.err.Error()).To(Equal(tc.expected))
		})
	}
}

// TestCredentialsRejectedError covers the error of a request the IAM token service refused: its text, and that
// errors.Is, errors.As and Classify see the sentinel, IAM's status and the authenticator's error through it.
func TestCredentialsRejectedError(t *testing.T) {
	authErr := errors.New("provided API key could not be found")
	testCases := []struct {
		name         string
		err          *CredentialsRejectedError
		expectedText string
	}{
		{
			name: "with the authenticator's error",
			err:  &CredentialsRejectedError{Operation: OpGetCluster, IAMStatus: http.StatusBadRequest, Err: authErr},
			expectedText: "kubernetesservice: the IAM token service rejected the credentials, nothing was sent to IBM Cloud Kubernetes " +
				"Service: GetCluster: the IAM token service answered HTTP 400: provided API key could not be found",
		},
		{
			name: "without one",
			err:  &CredentialsRejectedError{Operation: OpListVersions, IAMStatus: http.StatusForbidden},
			expectedText: "kubernetesservice: the IAM token service rejected the credentials, nothing was sent to IBM Cloud Kubernetes " +
				"Service: ListVersions: the IAM token service answered HTTP 403",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			wrapped := fmt.Errorf("getting IBM cluster dev: %w", tc.err)

			g.Expect(tc.err.Error()).To(Equal(tc.expectedText))
			g.Expect(errors.Is(wrapped, ErrCredentialsRejected)).To(BeTrue())
			g.Expect(errors.Is(wrapped, authErr)).To(Equal(tc.err.Err != nil), "the authenticator's error stays reachable")
			g.Expect(Classify(tc.err.Operation, wrapped)).To(Equal(ClassUnauthorized))
			var rejected *CredentialsRejectedError
			g.Expect(errors.As(wrapped, &rejected)).To(BeTrue())
			g.Expect(rejected.IAMStatus).To(Equal(tc.err.IAMStatus))
			var apiErr *APIError
			g.Expect(errors.As(wrapped, &apiErr)).To(BeFalse(), "an IAM answer is never an APIError")
		})
	}
}

func TestNewAPIError(t *testing.T) {
	const date = "Mon, 16 Nov 2026 03:00:00 GMT"
	testCases := []struct {
		name     string
		response *core.DetailedResponse
		expected APIError
	}{
		{
			name: "JSON body",
			response: &core.DetailedResponse{
				StatusCode: http.StatusBadRequest,
				Result:     map[string]any{"code": "E1437", "description": " too few workers ", "incidentID": "inc-1", "type": "BadRequest"},
			},
			expected: APIError{Operation: OpGetCluster, StatusCode: http.StatusBadRequest, Code: "E1437", Description: "too few workers", IncidentID: "inc-1"},
		},
		{
			name: "no body: incident from X-Request-Id",
			response: &core.DetailedResponse{
				StatusCode: http.StatusBadGateway,
				Headers:    http.Header{"X-Request-Id": []string{"req-1"}},
			},
			expected: APIError{Operation: OpGetCluster, StatusCode: http.StatusBadGateway, IncidentID: "req-1"},
		},
		{
			name: "non-string fields are ignored",
			response: &core.DetailedResponse{
				StatusCode: http.StatusConflict,
				Result:     map[string]any{"code": 7, "description": nil},
			},
			expected: APIError{Operation: OpGetCluster, StatusCode: http.StatusConflict},
		},
		{
			name:     "Retry-After in seconds",
			response: &core.DetailedResponse{StatusCode: 429, Headers: http.Header{"Retry-After": []string{"45"}}},
			expected: APIError{Operation: OpGetCluster, StatusCode: 429, RetryAfter: 45 * time.Second},
		},
		{
			name:     "Retry-After as an HTTP date, measured against the response Date",
			response: &core.DetailedResponse{StatusCode: 429, Headers: http.Header{"Retry-After": []string{"Mon, 16 Nov 2026 03:02:00 GMT"}, "Date": []string{date}}},
			expected: APIError{Operation: OpGetCluster, StatusCode: 429, RetryAfter: 2 * time.Minute},
		},
		{
			name:     "Retry-After as an HTTP date without a Date header is ignored",
			response: &core.DetailedResponse{StatusCode: 429, Headers: http.Header{"Retry-After": []string{"Mon, 16 Nov 2026 03:02:00 GMT"}}},
			expected: APIError{Operation: OpGetCluster, StatusCode: 429},
		},
		{
			name:     "Retry-After date in the past is ignored",
			response: &core.DetailedResponse{StatusCode: 429, Headers: http.Header{"Retry-After": []string{"Mon, 16 Nov 2026 02:00:00 GMT"}, "Date": []string{date}}},
			expected: APIError{Operation: OpGetCluster, StatusCode: 429},
		},
		{
			name:     "Retry-After date too far ahead is capped",
			response: &core.DetailedResponse{StatusCode: 429, Headers: http.Header{"Retry-After": []string{"Tue, 17 Nov 2026 03:00:00 GMT"}, "Date": []string{date}}},
			expected: APIError{Operation: OpGetCluster, StatusCode: 429, RetryAfter: time.Hour},
		},
		{
			name:     "Retry-After seconds too large are capped",
			response: &core.DetailedResponse{StatusCode: 429, Headers: http.Header{"Retry-After": []string{"999999999999"}}},
			expected: APIError{Operation: OpGetCluster, StatusCode: 429, RetryAfter: time.Hour},
		},
		{
			name:     "negative Retry-After is ignored",
			response: &core.DetailedResponse{StatusCode: 429, Headers: http.Header{"Retry-After": []string{"-5"}}},
			expected: APIError{Operation: OpGetCluster, StatusCode: 429},
		},
		{
			name:     "garbage Retry-After is ignored",
			response: &core.DetailedResponse{StatusCode: 429, Headers: http.Header{"Retry-After": []string{"soon"}}},
			expected: APIError{Operation: OpGetCluster, StatusCode: 429},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(*newAPIError(OpGetCluster, tc.response)).To(Equal(tc.expected))
		})
	}
}

// TestRateLimitBackoff covers the 30 s floor of MinRateLimitBackoff with and without IBM's Retry-After.
func TestRateLimitBackoff(t *testing.T) {
	testCases := []struct {
		name     string
		err      error
		expected time.Duration
	}{
		{name: "429 without Retry-After waits the minimum", err: &APIError{StatusCode: 429}, expected: MinRateLimitBackoff},
		{name: "429 with a shorter Retry-After waits the minimum", err: &APIError{StatusCode: 429, RetryAfter: 5 * time.Second}, expected: MinRateLimitBackoff},
		{name: "429 with a longer Retry-After waits Retry-After", err: fmt.Errorf("wrapped: %w", &APIError{StatusCode: 429, RetryAfter: 2 * time.Minute}), expected: 2 * time.Minute},
		{name: "any other error waits the minimum", err: errors.New("connection reset"), expected: MinRateLimitBackoff},
		{name: "nil waits the minimum", err: nil, expected: MinRateLimitBackoff},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			g.Expect(RateLimitBackoff(tc.err)).To(Equal(tc.expected))
		})
	}
}

// TestRateLimitedAnswer drives a 429 with Retry-After through the HTTP stack.
func TestRateLimitedAnswer(t *testing.T) {
	g := NewWithT(t)
	fake := newFakeIKS(t, replyWithHeaders(http.StatusTooManyRequests, map[string]string{"Retry-After": "120"}, []byte(`{"description":"Too many requests."}`)))
	service, _ := newTestService(t, fake)
	_, err := service.GetCluster(context.Background(), testIKSClusterID, testResourceGroupID)
	g.Expect(Classify(OpGetCluster, err)).To(Equal(ClassRateLimited))
	g.Expect(RateLimitBackoff(err)).To(Equal(2 * time.Minute))
}
