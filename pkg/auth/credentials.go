package auth

import "context"

// Credentials are the HTTP basic-auth credentials associated with a request
// when they are propagated through the request context.
type Credentials struct {
	User string
	Pass string
}

type credentialsKeyType struct{}

var credentialsKey = credentialsKeyType{}

// WithCredentials stores the given basic-auth credentials in ctx.
func WithCredentials(ctx context.Context, user, pass string) context.Context {
	return context.WithValue(ctx, credentialsKey, Credentials{User: user, Pass: pass})
}

// CredentialsFrom returns the credentials previously stored with
// WithCredentials. The boolean is false when the context carries none.
func CredentialsFrom(ctx context.Context) (Credentials, bool) {
	creds, ok := ctx.Value(credentialsKey).(Credentials)
	return creds, ok
}
