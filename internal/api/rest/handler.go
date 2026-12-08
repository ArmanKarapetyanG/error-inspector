package rest

//go:generate go -C ../../../tools tool moq -rm -out "$PWD/services_mock_test.go" -fmt goimports "$PWD" recordsService recoveryService historyService

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	nethttpmiddleware "github.com/oapi-codegen/nethttp-middleware"

	"github.com/ArmanKarapetyanG/error-inspector/internal/api/oapi"
	"github.com/ArmanKarapetyanG/error-inspector/internal/auth"
	"github.com/ArmanKarapetyanG/error-inspector/internal/domain"
	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
	"github.com/ArmanKarapetyanG/error-inspector/internal/service"
)

// Config controls API deadlines, request limits, pagination, and browser polling.
type Config struct {
	RequestTimeout          time.Duration
	MaxRequestBodyBytes     int64
	DefaultPageLimit        int
	MaxPageLimit            int
	HistoryPageLimit        int
	MaxHistoryPageLimit     int
	ClientRequestTimeout    time.Duration
	PollInterval            time.Duration
	MaxPreviousHistoryPages int
}

type recordsService interface {
	List(ctx context.Context, filter domain.ListFilter) (service.RecordPage, error)
	Summary(ctx context.Context, filter domain.RecordFilter) (domain.RecordSummary, error)
	ServiceNames(ctx context.Context) ([]string, error)
}

type recoveryService interface {
	StartTask(ctx context.Context, action service.RecordAction) (string, error)
	StartBulk(ctx context.Context, action service.BulkAction) (string, error)
	RevertProcessed(ctx context.Context, recordID, actor string) error
	GetTask(ctx context.Context, taskID string) (domain.AsyncTask, error)
	GetBulkJob(ctx context.Context, jobID string) (domain.BulkJob, error)
}

type historyService interface {
	List(ctx context.Context, filter domain.HistoryFilter) (domain.HistoryPage, error)
}

type handler struct {
	records       recordsService
	recovery      recoveryService
	history       historyService
	authenticator auth.Authenticator
	crossOrigin   *http.CrossOriginProtection
	logger        *logx.Logger
	mux           *http.ServeMux
	fallbackMux   *http.ServeMux
	config        Config
}

var _ oapi.StrictServerInterface = (*handler)(nil)

// NewHandler assembles authentication, request validation, and the generated API routes.
func NewHandler(
	ctx context.Context,
	records recordsService,
	recovery recoveryService,
	history historyService,
	authenticator auth.Authenticator,
	logger *logx.Logger,
	cfg Config,
) (http.Handler, error) {
	spec, err := oapi.GetSpec()
	if err != nil {
		return nil, fmt.Errorf("load openapi specification: %w", err)
	}
	if err = spec.Validate(ctx); err != nil {
		return nil, fmt.Errorf("validate openapi specification: %w", err)
	}

	h := &handler{
		records:       records,
		recovery:      recovery,
		history:       history,
		authenticator: authenticator,
		crossOrigin:   http.NewCrossOriginProtection(),
		logger:        logger,
		mux:           http.NewServeMux(),
		fallbackMux:   http.NewServeMux(),
		config:        cfg,
	}
	strict := oapi.NewStrictHandlerWithOptions(h, nil, oapi.StrictHTTPServerOptions{
		RequestErrorHandlerFunc:  h.writeRequestError,
		ResponseErrorHandlerFunc: h.writeError,
	})
	validator := nethttpmiddleware.OapiRequestValidatorWithOptions(spec, &nethttpmiddleware.Options{
		ErrorHandlerWithOpts: h.writeValidationError,
		Options: openapi3filter.Options{
			SkipSettingDefaults: true,
			// Authentication is enforced by the outer HTTP pipeline.
			AuthenticationFunc: openapi3filter.NoopAuthenticationFunc,
		},
	})
	oapi.HandlerWithOptions(strict, oapi.StdHTTPServerOptions{
		BaseRouter: h.mux,
		Middlewares: []oapi.MiddlewareFunc{
			func(next http.Handler) http.Handler { return h.validateFilterQuery(validator(next)) },
		},
		ErrorHandlerFunc: h.writeRequestError,
	})
	h.registerFallbackRoutes(spec.Paths)

	return h, nil
}

func (h *handler) registerFallbackRoutes(paths *openapi3.Paths) {
	// A separate mux keeps path-only fallbacks from conflicting with generated
	// method patterns when static paths overlap record ID parameters.
	for route, item := range paths.Map() {
		operations := item.Operations()
		methods := slices.Collect(maps.Keys(operations))
		if operations[http.MethodGet] != nil && item.Head == nil {
			methods = append(methods, http.MethodHead)
		}
		slices.Sort(methods)
		allowed := strings.Join(methods, ", ")
		h.fallbackMux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Allow", allowed)
			h.writeJSON(
				w,
				r,
				http.StatusMethodNotAllowed,
				oapi.ErrorResponse{Error: "method not allowed"},
			)
		})
	}
	h.fallbackMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		h.writeJSON(
			w,
			r,
			http.StatusNotFound,
			oapi.ErrorResponse{Error: "route not found"},
		)
	})
}
