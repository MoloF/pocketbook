package httpapi

import (
	"context"
	"net/http"

	"github.com/google/uuid"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/bff/access"
)

// Root is the staff of every brand. Its token has no brand, so each request
// of a brand operation names one in brandParam, and BFF serves it there as
// it serves that brand's staff.

// brandParam is the query parameter root names its brand in.
const brandParam = "brand_id"

// serveRoot serves root in the brand its request names, and logs what root
// did in which brand. The line holds no body, token or cookie.
func (a *API) serveRoot(w http.ResponseWriter, r *http.Request, rt route, who access.Identity) {
	brandID, brand, found := a.rootBrand(w, r)
	if !found {
		return
	}
	who.BrandID = brandID
	r = r.WithContext(context.WithValue(r.Context(), brandKey{}, brand))
	sw := &statusWriter{ResponseWriter: w}
	rt.handle(sw, r, who)
	a.logger.InfoContext(r.Context(), "root request",
		"route", rt.Method+" "+rt.Path, "operation", string(rt.Operation), "brand_id", brandID, "sub", who.PlayerID, "status", sw.status)
}

// rootBrand reads the brand root names and returns its canonical id and its
// settings. No UUID there is 400. A brand without settings in wallet-service
// is 404: GetBrand answers version 0 for any id, and UpdateBrand would make
// settings for a brand that does not exist.
func (a *API) rootBrand(w http.ResponseWriter, r *http.Request) (string, *walletv1.Brand, bool) {
	id, err := uuid.Parse(r.URL.Query().Get(brandParam))
	if err != nil {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "brand_id must be the UUID of a brand")
		return "", nil, false
	}
	brandID := id.String()
	response, err := a.wallet.GetBrand(r.Context(), &walletv1.GetBrandRequest{BrandId: brandID})
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "GetBrand", err)
		return "", nil, false
	}
	if response.GetBrand().GetVersion() == 0 {
		writeProblem(w, http.StatusNotFound, codeNotFound, "no such brand")
		return "", nil, false
	}
	return brandID, response.GetBrand(), true
}

// brandKey keys root's brand settings in the request's context.
type brandKey struct{}

// readBrand returns root's brand settings, read by serveRoot, so that GET
// /admin/brand does not read them again.
func readBrand(ctx context.Context) (*walletv1.Brand, bool) {
	brand, read := ctx.Value(brandKey{}).(*walletv1.Brand)
	return brand, read
}

// listBrands is GET /admin/brands: the brands root picks from, a page at a
// time.
func (a *API) listBrands(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	query := r.URL.Query()
	size, ok := pageSize(w, query.Get("page_size"))
	if !ok {
		return
	}
	response, err := a.wallet.ListBrands(r.Context(), &walletv1.ListBrandsRequest{PageSize: size, PageToken: query.Get("page_token")})
	if err != nil {
		a.writeCallError(r.Context(), w, walletService, "ListBrands", err)
		return
	}
	writeProto(w, http.StatusOK, response)
}

// statusWriter keeps the answer's status for root's log line.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(body)
}

// Unwrap lets http.ResponseController reach the connection.
func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
