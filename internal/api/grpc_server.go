package api

import (
	"context"
	"fmt"
	"net"

	"goflow/internal/jobs"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// JobServiceServer exposes a minimal gRPC interface for job submission and health checks.
type JobServiceServer struct {
	manager *jobs.Manager
}

type SubmitJobRequest struct {
	Type       string            `json:"type"`
	Payload    map[string]string `json:"payload"`
	Priority   int32             `json:"priority"`
	MaxRetries int32             `json:"max_retries"`
}

type SubmitJobResponse struct {
	JobID  string `json:"job_id"`
	Status string `json:"status"`
}

type HealthCheckRequest struct{}

type HealthCheckResponse struct {
	Healthy bool `json:"healthy"`
}

type JobServiceServerInterface interface {
	SubmitJob(context.Context, *SubmitJobRequest) (*SubmitJobResponse, error)
	HealthCheck(context.Context, *HealthCheckRequest) (*HealthCheckResponse, error)
}

func NewGRPCServer(manager *jobs.Manager) *grpc.Server {
	server := grpc.NewServer()
	RegisterJobServiceServer(server, &JobServiceServer{manager: manager})
	return server
}

func StartGRPCServer(addr string, manager *jobs.Manager) (*grpc.Server, net.Listener, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	server := NewGRPCServer(manager)
	go func() {
		_ = server.Serve(lis)
	}()
	return server, lis, nil
}

func (s *JobServiceServer) SubmitJob(ctx context.Context, req *SubmitJobRequest) (*SubmitJobResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if s.manager == nil {
		return nil, status.Error(codes.Internal, "job manager unavailable")
	}
	payload := make(map[string]any, len(req.Payload))
	for k, v := range req.Payload {
		payload[k] = v
	}
	job, err := s.manager.Submit(ctx, jobs.JobRequest{
		Type:       req.Type,
		Payload:    payload,
		Priority:   int(req.Priority),
		MaxRetries: int(req.MaxRetries),
	})
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &SubmitJobResponse{JobID: job.ID, Status: string(job.Status)}, nil
}

func (s *JobServiceServer) HealthCheck(ctx context.Context, req *HealthCheckRequest) (*HealthCheckResponse, error) {
	_ = ctx
	_ = req
	return &HealthCheckResponse{Healthy: true}, nil
}

func RegisterJobServiceServer(s *grpc.Server, srv *JobServiceServer) {
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: "goflow.JobService",
		HandlerType: (*JobServiceServerInterface)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "SubmitJob",
				Handler: func(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
					in := new(SubmitJobRequest)
					if err := dec(in); err != nil {
						return nil, err
					}
					if interceptor == nil {
						return srv.(*JobServiceServer).SubmitJob(ctx, in)
					}
					info := &grpc.UnaryServerInfo{
						Server:     srv,
						FullMethod: "/goflow.JobService/SubmitJob",
					}
					handler := func(ctx context.Context, req interface{}) (interface{}, error) {
						return srv.(*JobServiceServer).SubmitJob(ctx, req.(*SubmitJobRequest))
					}
					return interceptor(ctx, in, info, handler)
				},
			},
			{
				MethodName: "HealthCheck",
				Handler: func(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
					in := new(HealthCheckRequest)
					if err := dec(in); err != nil {
						return nil, err
					}
					if interceptor == nil {
						return srv.(*JobServiceServer).HealthCheck(ctx, in)
					}
					info := &grpc.UnaryServerInfo{
						Server:     srv,
						FullMethod: "/goflow.JobService/HealthCheck",
					}
					handler := func(ctx context.Context, req interface{}) (interface{}, error) {
						return srv.(*JobServiceServer).HealthCheck(ctx, req.(*HealthCheckRequest))
					}
					return interceptor(ctx, in, info, handler)
				},
			},
		},
		Streams:  nil,
		Metadata: "job_service.proto",
	}, srv)
}

func mapToJSON(payload map[string]string) map[string]any {
	result := make(map[string]any, len(payload))
	for k, v := range payload {
		result[k] = v
	}
	return result
}

func (s *SubmitJobRequest) GetType() string { return s.Type }
func (s *SubmitJobRequest) GetPayload() map[string]string { return s.Payload }
func (s *SubmitJobRequest) GetPriority() int32 { return s.Priority }
func (s *SubmitJobRequest) GetMaxRetries() int32 { return s.MaxRetries }
func (s *HealthCheckRequest) String() string { return fmt.Sprintf("%T", *s) }
