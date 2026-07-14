package importjob

import "testing"

func TestNormalizeMode(t *testing.T) {
	cases := map[string]string{
		"": "sso_to_build",
		"auto": "sso_to_build",
		"web": "web_sso",
		"sso": "web_sso",
		"json": "build_oauth",
		"sso_to_build": "sso_to_build",
		"to-build": "sso_to_build",
	}
	for in, want := range cases {
		got, err := NormalizeMode(in)
		if err != nil || got != want {
			t.Fatalf("NormalizeMode(%q)=%q,%v want %q", in, got, err, want)
		}
	}
	if _, err := NormalizeMode("nope"); err == nil {
		t.Fatal("expected error")
	}
}
