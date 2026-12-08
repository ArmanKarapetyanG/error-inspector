package domain

type Session struct {
	Authenticated bool
	CanWrite      bool
	Subject       string
	Username      string
	Email         string
	DisplayName   string
}

type UnauthenticatedError struct {
	Cause error
}

type ForbiddenError struct{}

func (e *UnauthenticatedError) Error() string {
	return "authentication required"
}

func (e *UnauthenticatedError) Unwrap() error {
	return e.Cause
}

func (e *ForbiddenError) Error() string {
	return "access denied"
}
