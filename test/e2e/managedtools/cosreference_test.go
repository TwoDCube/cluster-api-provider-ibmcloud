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
	"testing"

	. "github.com/onsi/gomega"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
)

// testCOSInstanceGUID is the GUID of testCOSInstanceCRN.
const testCOSInstanceGUID = "11111111-2222-3333-4444-555555555555"

func TestParseCOSReference(t *testing.T) {
	testCases := []struct {
		name  string
		field string
		crn   string
		named string
		want  COSReference
		// wantIdentifier is what the flavors render from the reference.
		wantIdentifier controlplanev1.COSInstanceIdentifier
		// wantErr are substrings of the error; nil means success.
		wantErr []string
	}{
		{name: "the default is the CRN", crn: testCOSInstanceCRN,
			want:           COSReference{Field: COSReferenceCRN, Value: testCOSInstanceCRN},
			wantIdentifier: controlplanev1.COSInstanceIdentifier{CRN: testCOSInstanceCRN}},
		{name: "crn", field: "crn", crn: testCOSInstanceCRN,
			want:           COSReference{Field: COSReferenceCRN, Value: testCOSInstanceCRN},
			wantIdentifier: controlplanev1.COSInstanceIdentifier{CRN: testCOSInstanceCRN}},
		{name: "id is the GUID of the CRN", field: "id", crn: testCOSInstanceCRN,
			want:           COSReference{Field: COSReferenceID, Value: testCOSInstanceGUID},
			wantIdentifier: controlplanev1.COSInstanceIdentifier{ID: testCOSInstanceGUID}},
		{name: "name", field: "name", crn: testCOSInstanceCRN, named: "managed-cluster-capi-registry",
			want:           COSReference{Field: COSReferenceName, Value: "managed-cluster-capi-registry"},
			wantIdentifier: controlplanev1.COSInstanceIdentifier{Name: "managed-cluster-capi-registry"}},
		{name: "a name ignored for crn", field: "crn", crn: testCOSInstanceCRN, named: "ignored",
			want:           COSReference{Field: COSReferenceCRN, Value: testCOSInstanceCRN},
			wantIdentifier: controlplanev1.COSInstanceIdentifier{CRN: testCOSInstanceCRN}},
		{name: "name without COS_INSTANCE_NAME", field: "name", crn: testCOSInstanceCRN,
			wantErr: []string{"E2E_MANAGED_COS_REFERENCE=name needs COS_INSTANCE_NAME", testCOSInstanceCRN}},
		{name: "name with a trailing newline", field: "name", crn: testCOSInstanceCRN, named: "registry\n",
			wantErr: []string{"without white space at its ends"}},
		{name: "an unknown field", field: "guid", crn: testCOSInstanceCRN,
			wantErr: []string{`E2E_MANAGED_COS_REFERENCE is "guid"; set crn (the default), id or name`}},
		{name: "upper case is not a field", field: "CRN", crn: testCOSInstanceCRN,
			wantErr: []string{`E2E_MANAGED_COS_REFERENCE is "CRN"`}},
		{name: "the CRN is always needed", field: "name", named: "registry",
			wantErr: []string{"COS_INSTANCE_CRN \"\" is not the CRN of a Cloud Object Storage instance"}},
		{name: "a bucket CRN", field: "id", crn: testCOSInstanceCRN[:len(testCOSInstanceCRN)-2] + ":bucket:roks-registry",
			wantErr: []string{"is not the CRN of a Cloud Object Storage instance"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := ParseCOSReference(tc.field, tc.crn, tc.named)
			if tc.wantErr != nil {
				g.Expect(err).To(HaveOccurred())
				for _, want := range tc.wantErr {
					g.Expect(err.Error()).To(ContainSubstring(want))
				}
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(tc.want))
			g.Expect(got.Identifier()).To(Equal(tc.wantIdentifier))
			g.Expect(got.ClusterctlVariables()).To(Equal(map[string]string{
				"COS_INSTANCE_REFERENCE": tc.want.Field, "COS_INSTANCE": tc.want.Value,
			}), "the variables the ROKS flavors read")
			g.Expect(got.String()).To(Equal(tc.want.Field + " " + tc.want.Value))
		})
	}
}

func TestCOSInstanceGUID(t *testing.T) {
	g := NewWithT(t)
	guid, err := COSInstanceGUID(testCOSInstanceCRN)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(guid).To(Equal(testCOSInstanceGUID))
	_, err = COSInstanceGUID("11111111-2222-3333-4444-555555555555")
	g.Expect(err).To(MatchError(ContainSubstring("is not the CRN of a Cloud Object Storage instance")))
}
