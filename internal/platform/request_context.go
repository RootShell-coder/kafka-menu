package platform

import "context"

type RequestMetadata struct {
	RequestID    string
	ClientIP     string
	Scheme       string
	Host         string
	TrustedProxy bool
}

type requestMetadataContextKey struct{}

func WithRequestMetadata(ctx context.Context, metadata RequestMetadata) context.Context {
	return context.WithValue(ctx, requestMetadataContextKey{}, metadata)
}

func WithRequestID(ctx context.Context, requestID string) context.Context {
	metadata := RequestMetadataFromContext(ctx)
	metadata.RequestID = requestID
	return WithRequestMetadata(ctx, metadata)
}

func RequestMetadataFromContext(ctx context.Context) RequestMetadata {
	metadata, _ := ctx.Value(requestMetadataContextKey{}).(RequestMetadata)
	return metadata
}
