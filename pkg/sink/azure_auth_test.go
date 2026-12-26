package sink

import "testing"

func TestAzureAuthValidationAndManagedIdentityConstruction(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		auth      AzureAuthOptions
		wantError bool
	}{
		{
			name: "sas connection string",
			auth: AzureAuthOptions{ConnectionString: "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=v"},
		},
		{
			name: "managed identity system assigned",
			auth: AzureAuthOptions{Namespace: "example.servicebus.windows.net", UseManagedIdentity: true},
		},
		{
			name: "managed identity user assigned",
			auth: AzureAuthOptions{Namespace: "example.servicebus.windows.net", UseManagedIdentity: true, ManagedIdentityClientID: "11111111-2222-3333-4444-555555555555"},
		},
		{
			name: "default credential chain",
			auth: AzureAuthOptions{Namespace: "example.servicebus.windows.net"},
		},
		{
			name:      "missing namespace",
			auth:      AzureAuthOptions{},
			wantError: true,
		},
		{
			name:      "partial service principal",
			auth:      AzureAuthOptions{Namespace: "example.servicebus.windows.net", TenantID: "tenant", ClientID: "client"},
			wantError: true,
		},
		{
			name:      "managed identity client id without managed identity",
			auth:      AzureAuthOptions{Namespace: "example.servicebus.windows.net", ManagedIdentityClientID: "id"},
			wantError: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.auth.validate(true)
			if tc.wantError {
				if err == nil {
					t.Fatal("validate() error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("validate() error = %v", err)
			}
			if tc.auth.usesSAS() {
				return
			}
			cred, err := tc.auth.buildCredential()
			if err != nil {
				t.Fatalf("buildCredential() error = %v", err)
			}
			if cred == nil {
				t.Fatal("buildCredential() = nil, want a credential")
			}
		})
	}
}

func TestAzureErrorsDoNotLeakConnectionSecrets(t *testing.T) {
	t.Parallel()
	const secret = "super-secret-shared-access-key-value"
	_, err := NewAzureServiceBusSink(nil, AzureServiceBusConfig{
		Queue: "work",
		Auth:  AzureAuthOptions{ConnectionString: "not-a-valid-connection-string-" + secret},
	})
	if err == nil {
		t.Fatal("NewAzureServiceBusSink() error = nil, want invalid connection string error")
	}
	if containsSecret(err.Error(), secret) {
		t.Errorf("error leaked the connection string secret: %v", err)
	}
}

func containsSecret(text, secret string) bool {
	for i := 0; i+len(secret) <= len(text); i++ {
		if text[i:i+len(secret)] == secret {
			return true
		}
	}
	return false
}
