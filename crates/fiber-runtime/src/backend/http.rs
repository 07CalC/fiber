use std::future::Future;

use http::{Request, Response};
use wasmtime_wasi_http::{
    Error, RequestOptions, WasiBody, WasiHttpCtxView, WasiHttpHooks, WasiHttpView,
};

use super::ComponentRunState;

pub(super) struct DenyOutgoingHttp;

type HttpCompletion = Box<dyn Future<Output = Result<(), Error>> + Send>;
type HttpExchange =
    Box<dyn Future<Output = Result<(Response<WasiBody>, HttpCompletion), Error>> + Send>;

impl WasiHttpHooks for DenyOutgoingHttp {
    fn send_request(
        &mut self,
        _request: Request<WasiBody>,
        _options: Option<RequestOptions>,
        _completion: HttpCompletion,
    ) -> HttpExchange {
        Box::new(async { Err(Error::HttpRequestDenied) })
    }
}

impl WasiHttpView for ComponentRunState {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http_ctx,
            table: &mut self.resource_table,
            hooks: &mut self.http_hooks,
        }
    }
}
