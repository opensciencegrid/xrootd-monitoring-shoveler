package main

import (
	"testing"

	"github.com/golang-jwt/jwt/v4"
)

func TestTokenHasScope(t *testing.T) {
	const required = "my_rabbit_server.write:xrd-mon/shoveled-xrd"

	tests := []struct {
		name   string
		claims jwt.MapClaims
		want   bool
	}{
		{
			name:   "exact scope",
			claims: jwt.MapClaims{"scope": required},
			want:   true,
		},
		{
			name:   "required scope among others",
			claims: jwt.MapClaims{"scope": required + " my_rabbit_server.write:xrd-mon/xrd.*.debug"},
			want:   true,
		},
		{
			name:   "required scope not first",
			claims: jwt.MapClaims{"scope": "my_rabbit_server.write:xrd-mon/xrd.*.debug  " + required},
			want:   true,
		},
		{
			name:   "only other scopes",
			claims: jwt.MapClaims{"scope": "my_rabbit_server.write:xrd-mon/xrd.*.debug"},
			want:   false,
		},
		{
			name:   "scope that only shares a prefix",
			claims: jwt.MapClaims{"scope": required + "-other"},
			want:   false,
		},
		{
			name:   "no scope claim",
			claims: jwt.MapClaims{},
			want:   false,
		},
		{
			name:   "scope claim is not a string",
			claims: jwt.MapClaims{"scope": []interface{}{required}},
			want:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tokenHasScope(tt.claims, required); got != tt.want {
				t.Errorf("tokenHasScope(%v) = %v, want %v", tt.claims["scope"], got, tt.want)
			}
		})
	}
}
