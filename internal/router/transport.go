package router

import (
	"bytes"
	"context"
	"io"
	"net/http"
)

// DirectTransport sends upstream requests with net/http and connection reuse.
type DirectTransport struct {
	Client *http.Client
}

// NewDirectTransport creates a DirectTransport. A nil client uses a fresh
// http.Client with default transport.
func NewDirectTransport(client *http.Client) *DirectTransport {
	if client == nil {
		client = &http.Client{}
	}
	return &DirectTransport{Client: client}
}

func (d *DirectTransport) client() *http.Client {
	if d == nil || d.Client == nil {
		return http.DefaultClient
	}
	return d.Client
}

func (d *DirectTransport) newHTTPRequest(ctx context.Context, req UpstreamRequest) (*http.Request, error) {
	httpReq, errNew := http.NewRequestWithContext(ctx, req.Method, req.URL, bytes.NewReader(req.Body))
	if errNew != nil {
		return nil, errNew
	}
	if req.Headers != nil {
		httpReq.Header = req.Headers.Clone()
	}
	httpReq.ContentLength = int64(len(req.Body))
	return httpReq, nil
}

// Do executes a non-streaming upstream request.
func (d *DirectTransport) Do(ctx context.Context, req UpstreamRequest) (UpstreamResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	httpReq, errNew := d.newHTTPRequest(ctx, req)
	if errNew != nil {
		return UpstreamResponse{}, errNew
	}
	resp, errDo := d.client().Do(httpReq)
	if errDo != nil {
		return UpstreamResponse{}, errDo
	}
	defer func() { _ = resp.Body.Close() }()
	body, errRead := io.ReadAll(resp.Body)
	if errRead != nil {
		return UpstreamResponse{}, errRead
	}
	return UpstreamResponse{
		StatusCode: resp.StatusCode,
		Headers:    resp.Header.Clone(),
		Body:       body,
	}, nil
}

// OpenStream starts a streaming upstream request and returns the response once
// headers are available. Non-2xx responses are also returned as streams so the
// router can read the error body and classify it.
func (d *DirectTransport) OpenStream(ctx context.Context, req UpstreamRequest) (UpstreamStream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	httpReq, errNew := d.newHTTPRequest(ctx, req)
	if errNew != nil {
		return nil, errNew
	}
	resp, errDo := d.client().Do(httpReq)
	if errDo != nil {
		return nil, errDo
	}
	return &directUpstreamStream{resp: resp}, nil
}

type directUpstreamStream struct {
	resp      *http.Response
	closeOnce bool
	pending   error
	done      bool
}

func (s *directUpstreamStream) StatusCode() int {
	if s == nil || s.resp == nil {
		return 0
	}
	return s.resp.StatusCode
}

func (s *directUpstreamStream) Headers() http.Header {
	if s == nil || s.resp == nil {
		return nil
	}
	return s.resp.Header.Clone()
}

func (s *directUpstreamStream) Read(ctx context.Context) ([]byte, bool, error) {
	if s == nil || s.resp == nil || s.resp.Body == nil {
		return nil, true, nil
	}
	if s.done {
		if s.pending != nil {
			errPending := s.pending
			s.pending = nil
			return nil, true, errPending
		}
		return nil, true, nil
	}
	if ctx != nil && ctx.Err() != nil {
		_ = s.Close()
		return nil, true, ctx.Err()
	}
	buf := make([]byte, 32*1024)
	n, errRead := s.resp.Body.Read(buf)
	if n > 0 {
		chunk := append([]byte(nil), buf[:n]...)
		if errRead != nil {
			if errRead == io.EOF {
				s.done = true
			} else {
				s.pending = errRead
			}
		}
		return chunk, false, nil
	}
	if errRead != nil {
		s.done = true
		if errRead == io.EOF {
			return nil, true, nil
		}
		return nil, true, errRead
	}
	return nil, false, nil
}

func (s *directUpstreamStream) Close() error {
	if s == nil || s.resp == nil || s.closeOnce {
		return nil
	}
	s.closeOnce = true
	return s.resp.Body.Close()
}
