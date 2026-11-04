package client

import (
	"context"
	"net/http"

	connect "connectrpc.com/connect/v2"
	connecthttp "connectrpc.com/connect/v2/connecthttp"

	v1 "agent-queue/gen/agentqueue/v1"
	"agent-queue/gen/agentqueue/v1/v1connect"
)

// Stream is the subset of the generated streaming client used by Subscriber.
// The generated v1connect.QueueServiceSubscribeClientStream satisfies it, and
// tests can provide their own implementation.
type Stream interface {
	// Receive returns the next server event. It returns an error matching
	// io.EOF (under errors.Is) when the server closes the stream cleanly.
	Receive() (*v1.SubscribeResponse, error)
	// Close releases the stream's resources. It is idempotent and may be called
	// after Receive has already failed.
	Close() error
}

// API is the subset of the generated service client used by Subscriber.
//
// Use NewAPI to adapt a generated client, or implement the interface with a
// fake in tests.
type API interface {
	// Subscribe opens a server-streaming subscription.
	Subscribe(ctx context.Context, req *v1.SubscribeRequest) (Stream, error)
	// Ack records the highest fully processed offset for a consumer.
	Ack(ctx context.Context, req *v1.AckRequest) (*v1.AckResponse, error)
}

// NewAPI adapts a generated QueueServiceClient so it can be passed to
// NewSubscriber.
func NewAPI(cc v1connect.QueueServiceClient) API {
	return &apiAdapter{cc: cc}
}

var _ API = (*apiAdapter)(nil)

type apiAdapter struct {
	cc v1connect.QueueServiceClient
}

func (a *apiAdapter) Subscribe(ctx context.Context, req *v1.SubscribeRequest) (Stream, error) {
	stream, err := a.cc.Subscribe(ctx, req)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

func (a *apiAdapter) Ack(ctx context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
	return a.cc.Ack(ctx, req)
}

// Dial builds a QueueService client for baseURL, for example
// "http://127.0.0.1:9090".
//
// A nil httpClient means http.DefaultClient, which is the right choice for
// long-lived streams because it has no overall request timeout. Pass
// connecthttp.WithProtoJSON() to switch from the default protobuf encoding to
// JSON, or any other connecthttp option.
//
// The returned client exposes the generated RPC methods; wrap it with NewAPI to
// use it with NewSubscriber.
func Dial(httpClient *http.Client, baseURL string, opts ...connecthttp.Option) v1connect.QueueServiceClient {
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return v1connect.NewQueueServiceClient(
		connect.NewClient(connecthttp.NewTransport(httpClient, baseURL, opts...)),
	)
}
