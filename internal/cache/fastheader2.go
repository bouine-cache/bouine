package cache

import (
	"reflect"
	"unsafe"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// noDefaultDateOffset is the reflect-computed (init) offset of fasthttp's unexported
// noDefaultDate field; zero means the field is absent and setNoDefaultDate is a no-op.
var noDefaultDateOffset = func() uintptr {
	t := reflect.TypeOf(fasthttp.ResponseHeader{})
	f, ok := t.FieldByName("noDefaultDate")
	if !ok {
		return 0 // field not found; setNoDefaultDate will be a no-op
	}
	return f.Offset
}()

// setNoDefaultDate sets the unexported flag so fasthttp does not auto-generate a Date
// in AppendBytes, which would overwrite the stored origin Date set via SetDateRaw.
func setNoDefaultDate(hdr *fasthttp.ResponseHeader) {
	if noDefaultDateOffset == 0 {
		return
	}
	ptr := (*bool)(unsafe.Pointer(uintptr(unsafe.Pointer(hdr)) + noDefaultDateOffset)) //nolint:gosec // G103: controlled unsafe for fasthttp interop
	*ptr = true
}

// getOrComputeFastHeader lazily builds the *fasthttp.ResponseHeader from stored static headers
// (skipStaticHeader lists exclusions), cached in obj.FastHeader (atomic.Value) for race-safe reuse.
func getOrComputeFastHeader(obj *api.Object) *fasthttp.ResponseHeader {
	if v := obj.FastHeader.Load(); v != nil {
		return v.(*fasthttp.ResponseHeader)
	}
	hdr := &fasthttp.ResponseHeader{}
	hdr.DisableNormalizing()
	obj.Header.WriteToFastHTTP(hdr)
	// Map check backstops a lost HasDate flag (pre-v6 decode, ADR-0053): no Date served at all.
	if obj.HasDate || obj.Header.Has(header.Date) {
		dateVal := obj.Header.Get(header.Date)
		header.SetDateRaw(hdr, dateVal)
	}
	if obj.HasConnectionList {
		stripConnectionListedHeaders(hdr, obj.Header)
	}
	if obj.HasNoCacheFields {
		stripNoCacheFields(hdr, obj.CacheControl)
	}
	hdr.SetStatusCode(obj.StatusCode)
	setNoDefaultDate(hdr)
	obj.FastHeader.Store(hdr)
	return hdr
}
