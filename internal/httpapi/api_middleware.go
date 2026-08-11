package httpapi

import "net/http"

func (s Server) apiHandler(next http.HandlerFunc) http.HandlerFunc {
	return s.csrfHandler(s.sessionHandler(next))
}
