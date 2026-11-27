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
	"fmt"
	"strings"

	controlplanev1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/controlplane/v1alpha1"
)

// This file selects how the ROKS lane's control plane references its registry instance. The lane always knows the
// instance by its CRN (COSInstanceCRNVariable), because the registry bucket check lists that instance's buckets; the
// control plane may reference the same instance by CRN, by GUID or by name (spec.openShift.imageRegistry.cos.reference),
// and CAPIBM resolves the reference through the Resource Controller. A run selects the field with COSReferenceVariable,
// so that one lane exercises each path on IBM Cloud by a variable alone, and the lane then checks that the control
// plane resolved the reference to COS_INSTANCE_CRN (status.cosInstance), which proves that a name or a GUID found the
// instance whose buckets the lane checks.

const (
	// COSReferenceVariable is the e2e configuration variable that selects the field of
	// spec.openShift.imageRegistry.cos.reference the ROKS lane's control plane sets: crn (the default), id or name.
	COSReferenceVariable = "E2E_MANAGED_COS_REFERENCE"
	// COSInstanceNameVariable is the e2e configuration variable with the name of the instance COS_INSTANCE_CRN, in the
	// lane's resource group (IBMCLOUD_RESOURCE_GROUP_ID); only E2E_MANAGED_COS_REFERENCE=name reads it.
	COSInstanceNameVariable = "COS_INSTANCE_NAME"

	// templateCOSInstanceVariable and templateCOSReferenceVariable are the variables the ROKS flavor templates read into
	// spec.openShift.imageRegistry.cos.reference: the value and the field it goes into.
	templateCOSInstanceVariable  = "COS_INSTANCE"
	templateCOSReferenceVariable = "COS_INSTANCE_REFERENCE"
)

// The fields COSReferenceVariable can select: the fields of controlplanev1.COSInstanceIdentifier.
const (
	COSReferenceCRN  = "crn"
	COSReferenceID   = "id"
	COSReferenceName = "name"
)

// COSReference is how the ROKS lane's control plane references the registry instance.
type COSReference struct {
	// Field is the field of spec.openShift.imageRegistry.cos.reference: COSReferenceCRN, COSReferenceID or
	// COSReferenceName.
	Field string
	// Value is the value of that field.
	Value string
}

// ParseCOSReference returns the reference the ROKS lane's control plane uses for the instance crn, or an error that
// names the variable to fix.
//
// Parameters:
//   - field is the value of COSReferenceVariable: "" or crn (the CRN itself), id (the GUID of the CRN) or name.
//   - crn is the value of COSInstanceCRNVariable, which the lane always needs (ValidateCOSInstanceCRN).
//   - name is the value of COSInstanceNameVariable; required, and without white space at its ends, only for name.
func ParseCOSReference(field, crn, name string) (COSReference, error) {
	if err := ValidateCOSInstanceCRN(crn); err != nil {
		return COSReference{}, err
	}
	switch field {
	case "", COSReferenceCRN:
		return COSReference{Field: COSReferenceCRN, Value: crn}, nil
	case COSReferenceID:
		guid, err := COSInstanceGUID(crn)
		if err != nil {
			return COSReference{}, err
		}
		return COSReference{Field: COSReferenceID, Value: guid}, nil
	case COSReferenceName:
		if name == "" || strings.TrimSpace(name) != name {
			return COSReference{}, fmt.Errorf("%s=%s needs %s, the name of the instance %s in the lane's resource group, "+
				"without white space at its ends; it is %q", COSReferenceVariable, COSReferenceName, COSInstanceNameVariable,
				crn, name)
		}
		return COSReference{Field: COSReferenceName, Value: name}, nil
	default:
		return COSReference{}, fmt.Errorf("%s is %q; set %s (the default), %s or %s", COSReferenceVariable, field,
			COSReferenceCRN, COSReferenceID, COSReferenceName)
	}
}

// ClusterctlVariables returns the template variables that make the ROKS flavors render the reference.
func (r COSReference) ClusterctlVariables() map[string]string {
	return map[string]string{templateCOSReferenceVariable: r.Field, templateCOSInstanceVariable: r.Value}
}

// Identifier returns spec.openShift.imageRegistry.cos.reference as the flavors render it from ClusterctlVariables, for
// the lane's check of the created control plane.
func (r COSReference) Identifier() controlplanev1.COSInstanceIdentifier {
	switch r.Field {
	case COSReferenceID:
		return controlplanev1.COSInstanceIdentifier{ID: r.Value}
	case COSReferenceName:
		return controlplanev1.COSInstanceIdentifier{Name: r.Value}
	default:
		return controlplanev1.COSInstanceIdentifier{CRN: r.Value}
	}
}

// String names the reference in the lane's log, for example "name team-registry".
func (r COSReference) String() string {
	return r.Field + " " + r.Value
}

// COSInstanceGUID returns the GUID of the instance an instance CRN names: its eighth segment,
// crn:v1:<cname>:<ctype>:cloud-object-storage:<location>:a/<account ID>:<GUID>::.
//
// Parameters:
//   - crn is an instance CRN that ValidateCOSInstanceCRN accepts.
func COSInstanceGUID(crn string) (string, error) {
	if err := ValidateCOSInstanceCRN(crn); err != nil {
		return "", err
	}
	return strings.Split(crn, ":")[7], nil
}
