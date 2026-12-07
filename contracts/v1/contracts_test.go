package contracts_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

const schemaBaseURL = "https://nagare.dev/contracts/v1/"

var contractNames = []string{
	"approval",
	"artifact",
	"assignment",
	"capability-request",
	"evaluation",
	"pack",
	"receipt",
}

var schemaResources = append(append([]string{}, contractNames...), "common")

var scenarios = []string{"software-change", "ml-experiment"}

func TestV1ContractsAcceptReferenceScenarios(t *testing.T) {
	compiled := compileContracts(t)

	for _, scenario := range scenarios {
		for _, contract := range contractNames {
			t.Run(scenario+"/"+contract, func(t *testing.T) {
				document := readDocument(t, filepath.Join("fixtures", scenario, contract+".json"))
				if err := compiled[contract].Validate(document); err != nil {
					t.Fatalf("validate reference fixture: %v", err)
				}
			})
		}
	}
	for fixture, contract := range map[string]string{"delivery-approval": "approval", "test-report": "artifact"} {
		document := readDocument(t, filepath.Join("fixtures", "software-change", fixture+".json"))
		if err := compiled[contract].Validate(document); err != nil {
			t.Errorf("validate reference fixture %s: %v", fixture, err)
		}
	}
}

func TestV1ContractsRejectMissingSafetyFields(t *testing.T) {
	compiled := compileContracts(t)
	tests := []struct {
		name     string
		contract string
		field    string
	}{
		{name: "assignment budget", contract: "assignment", field: "budget"},
		{name: "assignment output contract", contract: "assignment", field: "output_contract"},
		{name: "assignment capability declaration", contract: "assignment", field: "capabilities"},
		{name: "pack capability declaration", contract: "pack", field: "capabilities"},
		{name: "approval proposal digest", contract: "approval", field: "proposal_digest"},
		{name: "approval idempotency key", contract: "approval", field: "idempotency_key"},
		{name: "receipt idempotency key", contract: "receipt", field: "idempotency_key"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			document := readDocument(
				t,
				filepath.Join("fixtures", "software-change", test.contract+".json"),
			)
			delete(document, test.field)

			err := compiled[test.contract].Validate(document)
			if err == nil {
				t.Fatalf("accepted document without required field %q", test.field)
			}
			if !strings.Contains(err.Error(), test.field) {
				t.Fatalf("validation error %q does not identify missing field %q", err, test.field)
			}
		})
	}
}

func TestV1ContractsRejectInconsistentData(t *testing.T) {
	compiled := compileContracts(t)
	for _, tc := range []struct {
		name, contract, location string
		edit                     func(map[string]any)
	}{
		{"malformed expiry", "approval", "/expires_at", func(d map[string]any) { d["expires_at"] = "unset" }},
		{"rejected approval grants capabilities", "approval", "/granted_capabilities", func(d map[string]any) { d["decision"] = "rejected" }},
		{"inline content exceeds byte cap", "artifact", "/size_bytes", func(d map[string]any) {
			d["location"] = map[string]any{"kind": "inline", "content": "fixture"}
			d["size_bytes"] = float64(1048577)
		}},
		{"invalid media type", "artifact", "/media_type", func(d map[string]any) { d["media_type"] = "text" }},
		{"unattributed context", "assignment", "/context_refs", func(d map[string]any) { d["context_refs"] = []any{"fixture://context"} }},
		{"noncanonical scope", "assignment", "/owned_paths", func(d map[string]any) { d["owned_paths"] = []any{"./internal/example"} }},
		{"empty capability constraint", "capability-request", "/capabilities", func(d map[string]any) {
			d["capabilities"].([]any)[0].(map[string]any)["constraints"] = map[string]any{}
		}},
		{"passed evaluation with failed criterion", "evaluation", "/criteria/0/verdict", func(d map[string]any) {
			d["criteria"].([]any)[0].(map[string]any)["verdict"] = "failed"
		}},
		{"passed criterion without evidence", "evaluation", "/criteria/0/evidence", func(d map[string]any) {
			d["criteria"].([]any)[0].(map[string]any)["evidence"] = []any{}
		}},
		{"unhashed workflow", "pack", "/workflows", func(d map[string]any) {
			d["workflows"] = map[string]any{"dags/software-change.yaml": ""}
		}},
		{"applied receipt without evidence", "receipt", "external_ref", func(d map[string]any) {
			d["artifacts"] = []any{}
			delete(d, "external_ref")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := readDocument(t, filepath.Join("fixtures", "software-change", tc.contract+".json"))
			tc.edit(doc)
			if err := compiled[tc.contract].Validate(doc); err == nil || !strings.Contains(err.Error(), tc.location) {
				t.Errorf("validation error = %v, want %s", err, tc.location)
			}
		})
	}
}

type fixtureCapability struct {
	Name        string
	Access      string
	Constraints map[string][]string
}

type fixtureArtifactRef struct {
	ID     string
	Digest string
}

type referenceFixture struct {
	ID                  string
	Digest              string
	Kind                string
	ApprovalID          string `json:"approval_id"`
	DeliveryDigest      string `json:"delivery_digest"`
	WorkItemID          string `json:"work_item_id"`
	SizeBytes           int    `json:"size_bytes"`
	Capabilities        []fixtureCapability
	GrantedCapabilities []fixtureCapability `json:"granted_capabilities"`
	Workflows           map[string]string
	Assets              map[string]string
	Location            struct{ Kind, Content string }
	Subject             struct{ ID string }
	Artifacts           []fixtureArtifactRef
	SubjectArtifacts    []fixtureArtifactRef `json:"subject_artifacts"`
	Criteria            []struct {
		Name     string
		Evidence []fixtureArtifactRef
	}
}

func TestReferenceScenarioLinks(t *testing.T) {
	for _, scenario := range scenarios {
		t.Run(scenario, func(t *testing.T) {
			dir := filepath.Join("fixtures", scenario)
			pack := readReferenceFixture(t, dir, "pack")
			verifyPinnedFiles(t, dir, pack)

			request := readReferenceFixture(t, dir, "capability-request")
			approval := readReferenceFixture(t, dir, "approval")
			assignment := readReferenceFixture(t, dir, "assignment")
			if request.Subject.ID != assignment.ID {
				t.Errorf("request subject %s does not match assignment %s", request.Subject.ID, assignment.ID)
			}
			verifyCapabilitySubset(t, "request", request.Capabilities, pack.Capabilities)
			verifyCapabilitySubset(t, "approval", approval.GrantedCapabilities, request.Capabilities)
			verifyCapabilitySubset(t, "assignment", assignment.Capabilities, approval.GrantedCapabilities)

			artifact := readReferenceFixture(t, dir, "artifact")
			artifacts := map[string]string{artifact.ID: artifact.Digest}
			receipt := readReferenceFixture(t, dir, "receipt")
			delivery := readReferenceFixture(t, dir, "delivery")
			if receipt.WorkItemID != delivery.WorkItemID || receipt.DeliveryDigest != fixtureDigest(readFixtureBytes(t, dir, "delivery.json")) {
				t.Error("receipt does not bind to its delivery and work item")
			}
			if receipt.ApprovalID != "" {
				deliveryApproval := readReferenceFixture(t, dir, "delivery-approval")
				if receipt.ApprovalID != deliveryApproval.ID || receipt.DeliveryDigest != deliveryApproval.DeliveryDigest {
					t.Error("receipt does not match delivery approval")
				}
				report := readReferenceFixture(t, dir, "test-report")
				artifacts[report.ID] = report.Digest
				if report.Kind != "test-report" || report.Location.Kind != "inline" || report.SizeBytes != len(report.Location.Content) || report.Digest != fixtureDigest([]byte(report.Location.Content)) {
					t.Error("software-change test report has inconsistent content metadata")
				}
			}
			evaluation := readReferenceFixture(t, dir, "evaluation")
			references := append(append(receipt.Artifacts, delivery.Artifacts...), evaluation.SubjectArtifacts...)
			for _, criterion := range evaluation.Criteria {
				references = append(references, criterion.Evidence...)
				if criterion.Name == "Focused tests pass under the race detector" && !slices.ContainsFunc(criterion.Evidence, func(ref fixtureArtifactRef) bool {
					return ref.ID == "software-change-test-report"
				}) {
					t.Error("race-detector criterion must cite the test report")
				}
			}
			for _, ref := range references {
				if artifacts[ref.ID] != ref.Digest {
					t.Errorf("unknown or mismatched fixture artifact: %+v", ref)
				}
			}
		})
	}
}

func verifyPinnedFiles(t *testing.T, dir string, pack referenceFixture) {
	t.Helper()
	for file, digest := range pack.Workflows {
		if _, ok := pack.Assets[file]; ok {
			t.Errorf("file %s is listed as both workflow and asset", file)
		}
		if fixtureDigest(readFixtureBytes(t, dir, file)) != digest {
			t.Errorf("workflow %s does not match its pinned digest", file)
		}
	}
	for file, digest := range pack.Assets {
		if fixtureDigest(readFixtureBytes(t, dir, file)) != digest {
			t.Errorf("asset %s does not match its pinned digest", file)
		}
	}
}

func verifyCapabilitySubset(t *testing.T, stage string, subset, parent []fixtureCapability) {
	t.Helper()
	for _, capability := range subset {
		index := slices.IndexFunc(parent, func(p fixtureCapability) bool {
			return p.Name == capability.Name && p.Access == capability.Access
		})
		if index < 0 {
			t.Errorf("%s capability %s:%s is absent from the parent grant", stage, capability.Name, capability.Access)
			continue
		}
		for key, permitted := range parent[index].Constraints {
			values := capability.Constraints[key]
			if len(values) == 0 {
				t.Errorf("%s capability %s lacks the parent constraint %s", stage, capability.Name, key)
			}
			for _, value := range values {
				if !slices.ContainsFunc(permitted, func(scope string) bool {
					return scope == value || (key == "paths" && strings.HasSuffix(scope, "/") && strings.HasPrefix(value, scope))
				}) {
					t.Errorf("%s capability %s widens %s to %q", stage, capability.Name, key, value)
				}
			}
		}
	}
}

func fixtureDigest(content []byte) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(content))
}

func readReferenceFixture(t *testing.T, dir, name string) referenceFixture {
	t.Helper()
	var document referenceFixture
	if err := json.Unmarshal(readFixtureBytes(t, dir, name+".json"), &document); err != nil {
		t.Fatalf("decode %s fixture: %v", name, err)
	}
	return document
}

func readFixtureBytes(t *testing.T, dir, name string) []byte {
	t.Helper()
	if !filepath.IsLocal(name) || filepath.Clean(name) != name {
		t.Fatalf("invalid fixture path %q", name)
	}
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func compileContracts(t *testing.T) map[string]*jsonschema.Schema {
	t.Helper()

	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat = true
	for _, name := range schemaResources {
		path := filepath.Join("schemas", name+".schema.json")
		document, err := os.Open(path)
		if err != nil {
			t.Fatalf("open schema %s: %v", name, err)
		}
		if err := compiler.AddResource(schemaBaseURL+name+".schema.json", document); err != nil {
			_ = document.Close()
			t.Fatalf("register schema %s: %v", name, err)
		}
		if err := document.Close(); err != nil {
			t.Fatalf("close schema %s: %v", name, err)
		}
	}

	compiled := make(map[string]*jsonschema.Schema, len(contractNames))
	for _, name := range contractNames {
		schema, err := compiler.Compile(schemaBaseURL + name + ".schema.json")
		if err != nil {
			t.Fatalf("compile schema %s: %v", name, err)
		}
		compiled[name] = schema
	}
	return compiled
}

func readDocument(t *testing.T, path string) map[string]any {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var document map[string]any
	if err := json.Unmarshal(data, &document); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	if document == nil {
		t.Fatalf("decode %s: expected JSON object", path)
	}
	return document
}
