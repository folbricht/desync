package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"
)

// The file and profile come from the config, the environment, or a default.
func TestRefreshableSharedCredentials(t *testing.T) {
	const file = "testdata/example.ini"
	absFile, err := filepath.Abs(file)
	require.NoError(t, err)

	// Home directory with the file in the default location
	home := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(home, ".aws"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(home, ".aws", "credentials"),
		[]byte("[default]\naws_access_key_id = homeKey\naws_secret_access_key = homeSecret\n"), 0644))

	withToken := credentials.Value{AccessKeyID: "accessKey", SecretAccessKey: "secret", SessionToken: "token"}
	fromHome := credentials.Value{AccessKeyID: "homeKey", SecretAccessKey: "homeSecret"}
	noToken := credentials.Value{AccessKeyID: "accessKey", SecretAccessKey: "secret"}

	for name, test := range map[string]struct {
		file, profile       string
		envFile, envProfile string
		expected            credentials.Value
		fails               bool
	}{
		"file":                     {file: file, expected: withToken},
		"file and profile":         {file: file, profile: "no_token", expected: noToken},
		"colons in the file":       {file: file, profile: "with_colon", expected: noToken},
		"environment":              {envFile: file, envProfile: "no_token", expected: noToken},
		"environment, full path":   {envFile: absFile, expected: withToken},
		"not from the environment": {file: file, profile: "default", envFile: "missing.ini", envProfile: "no_token", expected: withToken},
		"default":                  {expected: fromHome},
		"missing file":             {file: "missing.ini", fails: true},
		"missing profile":          {file: file, profile: "missing", fails: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("HOME", home)
			t.Setenv("USERPROFILE", home)
			t.Setenv("AWS_SHARED_CREDENTIALS_FILE", test.envFile)
			t.Setenv("AWS_PROFILE", test.envProfile)

			// The provider ignores the credential context, so nil is fine here.
			creds, err := NewRefreshableSharedCredentials(test.file, test.profile, time.Now).GetWithContext(nil)
			if test.fails {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.expected, creds)
		})
	}
}

// Credentials expire after a minute, and then are read again.
func TestRefreshableSharedCredentialsExpiry(t *testing.T) {
	now := time.Now()
	p := RefreshableSharedCredentialsProvider{Filename: "testdata/example.ini", now: func() time.Time { return now }}

	_, err := p.Retrieve()
	require.NoError(t, err)
	require.False(t, p.IsExpired())

	now = now.Add(2 * time.Minute)
	require.True(t, p.IsExpired())

	_, err = p.Retrieve()
	require.NoError(t, err)
	require.False(t, p.IsExpired())
}
