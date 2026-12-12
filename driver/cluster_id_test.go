package driver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
)

func TestClusterIDStartupValidation(t *testing.T) {
	tests := []struct {
		name  string
		id    string
		valid bool
	}{
		{"empty", "", true},
		{"sixteen bytes", "1234567890123456", true},
		{"seventeen bytes", "12345678901234567", false},
		{"multibyte boundary", strings.Repeat("é", 8), true},
		{"multibyte over limit", strings.Repeat("é", 9), false},
		{"invalid utf8", string([]byte{0xff}), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("SFCSI_K8S_CLUSTER_ID", tt.id)
			d := &Driver{Controller: &ControllerServer{}}
			err := d.Run("")
			if tt.valid {
				if err == nil || !strings.Contains(err.Error(), "invalid endpoint") {
					t.Fatalf("expected endpoint error after validation, got %v", err)
				}
				if d.Controller.k8sClusterID != tt.id {
					t.Fatalf("cluster ID = %q, want %q", d.Controller.k8sClusterID, tt.id)
				}
			} else if err == nil || !strings.Contains(err.Error(), "SFCSI_K8S_CLUSTER_ID") {
				t.Fatalf("expected cluster ID validation error, got %v", err)
			}
		})
	}
}

func TestClusterIDVolumeAttributes(t *testing.T) {
	transport := http.DefaultTransport.(*http.Transport)
	originalTLSConfig := transport.TLSClientConfig
	t.Cleanup(func() { transport.TLSClientConfig = originalTLSConfig })

	type backendRequest struct {
		method string
		params map[string]interface{}
	}
	received := make(chan backendRequest, 1)
	backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Method string                 `json:"method"`
			Params map[string]interface{} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode backend request: %v", err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		result := map[string]interface{}{}
		switch request.Method {
		case "GetAPI", "GetLimits", "GetClusterVersionInfo":
		case "GetAccountByName":
			result["account"] = map[string]interface{}{"accountID": 1}
		case "GetClusterInfo":
			result["clusterInfo"] = map[string]interface{}{}
		case "ListVolumesForAccount":
			result["volumes"] = []interface{}{}
		case "ListActiveVolumes":
			result["volumes"] = []interface{}{map[string]interface{}{
				"volumeID": 1, "accountID": 1, "status": "active",
			}}
		case "ListSnapshots":
			result["snapshots"] = []interface{}{map[string]interface{}{
				"snapshotID": 2, "volumeID": 1,
			}}
		case "CreateVolume", "CloneVolume":
			received <- backendRequest{method: request.Method, params: request.Params}
			result["volume"] = map[string]interface{}{
				"volumeID": 3, "accountID": 1, "totalSize": MinVolumeSizeBytes,
			}
		default:
			t.Errorf("unexpected backend method %q", request.Method)
			http.Error(w, "unexpected method", http.StatusInternalServerError)
			return
		}
		if err := json.NewEncoder(w).Encode(map[string]interface{}{"id": 1, "result": result}); err != nil {
			t.Errorf("encode backend response: %v", err)
		}
	}))
	defer backend.Close()

	tests := []struct {
		name   string
		id     string
		source *csi.VolumeContentSource
		method string
	}{
		{"unset", "", nil, "CreateVolume"},
		{"new volume", "cluster-a", nil, "CreateVolume"},
		{"volume clone", "cluster-a", &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "1"}}}, "CloneVolume"},
		{"snapshot restore", "cluster-a", &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: "1:2"}}}, "CloneVolume"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cs := NewControllerServer(0, 0)
			cs.k8sClusterID = tt.id
			req := &csi.CreateVolumeRequest{
				Name: "test-volume",
				VolumeCapabilities: []*csi.VolumeCapability{{
					AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
				}},
				Parameters: map[string]string{
					"endpoint": strings.TrimPrefix(backend.URL, "https://"),
					"username": "user!", "password": "password!", "tenant": "tenant!",
					"csi.storage.k8s.io/pvc/name": "test-pvc",
				},
				VolumeContentSource: tt.source,
			}
			if _, err := cs.CreateVolume(context.Background(), req); err != nil {
				t.Fatalf("CreateVolume: %v", err)
			}
			var request backendRequest
			select {
			case request = <-received:
			default:
				t.Fatalf("%s was not called", tt.method)
			}
			if request.method != tt.method {
				t.Fatalf("backend method = %s, want %s", request.method, tt.method)
			}
			attrs, ok := request.params["attributes"].(map[string]interface{})
			if !ok {
				t.Fatalf("attributes missing from %s request: %v", tt.method, request.params)
			}
			if got, exists := attrs["k8s_cluster_id"]; (tt.id == "" && exists) || (tt.id != "" && got != tt.id) {
				t.Errorf("k8s_cluster_id = %v (present %v), want %q", got, exists, tt.id)
			}
			if attrs["pvc_name"] != "test-pvc" || attrs["pv_name"] != "test-volume" {
				t.Errorf("existing Kubernetes attributes missing: %v", attrs)
			}
		})
	}
}
