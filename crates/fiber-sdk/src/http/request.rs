use std::{cell::OnceCell, fmt, io::Read};

use ::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use serde::de::DeserializeOwned;

use super::{IncomingRequest, Method, Scheme};

const BODY_LIMIT: usize = 1024 * 1024;

/// Incoming request metadata and a body that is read at most once.
pub struct Request {
    raw: IncomingRequest,
    method: Method,
    target: String,
    scheme: Option<Scheme>,
    authority: Option<String>,
    headers: HeaderMap,
    query: OnceCell<Vec<(String, String)>>,
    body: OnceCell<Result<Vec<u8>, RequestError>>,
}

impl Request {
    /// The request method, including extension methods.
    pub fn method(&self) -> &Method {
        &self.method
    }

    /// The original, percent-encoded path without the query string.
    pub fn path(&self) -> &str {
        self.target.split('?').next().unwrap_or_default()
    }

    /// The original path and query, or an empty string if neither was supplied.
    pub fn path_with_query(&self) -> &str {
        &self.target
    }

    /// The scheme exposed by the WASI host, if supplied.
    pub fn scheme(&self) -> Option<&Scheme> {
        self.scheme.as_ref()
    }

    /// The request authority, including its port when present.
    pub fn authority(&self) -> Option<&str> {
        self.authority.as_deref()
    }

    /// The encoded query string without its leading `?`.
    pub fn query_string(&self) -> Option<&str> {
        self.target.split_once('?').map(|(_, query)| query)
    }

    /// Decoded query pairs in order, preserving duplicates and empty values.
    pub fn query_params(&self) -> &[(String, String)] {
        self.query.get_or_init(|| {
            form_urlencoded::parse(self.query_string().unwrap_or_default().as_bytes())
                .into_owned()
                .collect()
        })
    }

    /// Return the first value for `name`.
    pub fn query_param(&self, name: &str) -> Option<&str> {
        self.query_values(name).next()
    }

    /// Return all values for `name` in the order they appeared.
    pub fn query_values(&self, name: &str) -> impl Iterator<Item = &str> {
        self.query_params()
            .iter()
            .filter_map(move |(key, value)| (key == name).then_some(value.as_str()))
    }

    /// Deserialize URL-encoded query fields into a Serde type.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError::InvalidQuery`] if fields cannot be deserialized.
    /// Use [`Request::query_values`] to read repeated keys without deserialization.
    pub fn query<T: DeserializeOwned>(&self) -> Result<T, RequestError> {
        serde_urlencoded::from_str(self.query_string().unwrap_or_default())
            .map_err(|error| RequestError::InvalidQuery(error.to_string()))
    }

    /// Headers exposed to the workflow, with case-insensitive names and repeated values.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The first UTF-8 value, or `None` for a missing or non-UTF-8 header.
    pub fn header(&self, name: &str) -> Option<&str> {
        std::str::from_utf8(self.header_bytes(name)?).ok()
    }

    /// The first header value as bytes, including non-UTF-8 values.
    pub fn header_bytes(&self, name: &str) -> Option<&[u8]> {
        self.headers.get(name).map(HeaderValue::as_bytes)
    }

    /// Iterate over all values of a header in order. An absent header yields
    /// an empty iterator.
    pub fn header_values(&self, name: &str) -> impl Iterator<Item = &HeaderValue> {
        self.headers.get_all(name).iter()
    }

    /// The `Content-Type` header as sent, including any parameters.
    pub fn content_type(&self) -> Option<&str> {
        self.header("content-type")
    }

    /// Read and cache the bytes, up to Fiber's 1 MiB HTTP body limit.
    ///
    /// # Errors
    ///
    /// Returns a `RequestError` if the body is unavailable, unreadable, or
    /// over the limit. Subsequent reads reuse the cached result.
    pub fn body_bytes(&self) -> Result<&[u8], RequestError> {
        self.body
            .get_or_init(|| self.read_body())
            .as_deref()
            .map_err(Clone::clone)
    }

    /// Apply a stricter application limit to the buffered body.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError::BodyTooLarge`] if the cached bytes exceed
    /// `limit`, or propagates errors from [`Request::body_bytes`].
    pub fn body_bytes_with_limit(&self, limit: usize) -> Result<&[u8], RequestError> {
        let bytes = self.body_bytes()?;
        if bytes.len() > limit {
            return Err(RequestError::BodyTooLarge { limit });
        }
        Ok(bytes)
    }

    /// Return the body as UTF-8 text.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError::InvalidText`] for non-UTF-8 bytes, or propagates
    /// errors from [`Request::body_bytes`].
    pub fn text(&self) -> Result<&str, RequestError> {
        std::str::from_utf8(self.body_bytes()?).map_err(|_| RequestError::InvalidText)
    }

    /// Deserialize the body as JSON. The caller can inspect `content_type()`
    /// separately if the endpoint requires a particular media type.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError::InvalidJson`] for malformed or incompatible
    /// JSON, or propagates errors from [`Request::body_bytes`].
    pub fn json<T: DeserializeOwned>(&self) -> Result<T, RequestError> {
        serde_json::from_slice(self.body_bytes()?)
            .map_err(|error| RequestError::InvalidJson(error.to_string()))
    }

    /// Deserialize the body as URL-encoded form fields.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError::InvalidForm`] if the fields cannot be deserialized,
    /// or propagates errors from [`Request::body_bytes`].
    pub fn form<T: DeserializeOwned>(&self) -> Result<T, RequestError> {
        serde_urlencoded::from_bytes(self.body_bytes()?)
            .map_err(|error| RequestError::InvalidForm(error.to_string()))
    }

    /// Recover the raw request for direct WASI access. Use this before reading
    /// the buffered body if you need the original input stream.
    pub fn into_inner(self) -> IncomingRequest {
        self.raw
    }

    fn read_body(&self) -> Result<Vec<u8>, RequestError> {
        let body = self
            .raw
            .consume()
            .map_err(|()| RequestError::BodyUnavailable)?;
        let stream = body.stream().map_err(|()| RequestError::BodyUnavailable)?;
        let mut bytes = Vec::new();
        stream
            .take(BODY_LIMIT as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|error| RequestError::BodyRead(error.to_string()))?;
        if bytes.len() > BODY_LIMIT {
            return Err(RequestError::BodyTooLarge { limit: BODY_LIMIT });
        }
        Ok(bytes)
    }
}

impl TryFrom<IncomingRequest> for Request {
    type Error = RequestError;

    /// Wrap the raw request and copy its metadata without consuming the body.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError::InvalidHeader`] if a host header cannot be
    /// represented in a Rust header map.
    fn try_from(raw: IncomingRequest) -> Result<Self, Self::Error> {
        let mut headers = HeaderMap::new();
        for (name, value) in raw.headers().entries() {
            let name =
                HeaderName::from_bytes(name.as_bytes()).map_err(|_| RequestError::InvalidHeader)?;
            let value =
                HeaderValue::from_maybe_shared(value).map_err(|_| RequestError::InvalidHeader)?;
            headers
                .try_append(name, value)
                .map_err(|_| RequestError::InvalidHeader)?;
        }
        Ok(Self {
            method: raw.method(),
            target: raw.path_with_query().unwrap_or_default(),
            scheme: raw.scheme(),
            authority: raw.authority(),
            raw,
            headers,
            query: OnceCell::new(),
            body: OnceCell::new(),
        })
    }
}

/// A failure to read or deserialize an incoming request.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum RequestError {
    /// A host header could not be represented in a Rust header map.
    InvalidHeader,
    /// Query fields could not be deserialized; contains the parser's diagnostic.
    InvalidQuery(String),
    /// The request or native body stream was already consumed.
    BodyUnavailable,
    /// Reading the body stream failed; contains the I/O diagnostic.
    BodyRead(String),
    /// The body exceeded a configured size limit.
    BodyTooLarge {
        /// Maximum accepted size in bytes.
        limit: usize,
    },
    /// The body is not valid UTF-8.
    InvalidText,
    /// The body is not valid for the requested JSON type.
    InvalidJson(String),
    /// The body is not valid for the requested form type.
    InvalidForm(String),
}

impl RequestError {
    /// Status used by [`super::serve!`]: 413 for body size limits, otherwise 400.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::BodyTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
            _ => StatusCode::BAD_REQUEST,
        }
    }

    pub(super) fn message(&self) -> &'static str {
        match self {
            Self::InvalidHeader => "Invalid request headers",
            Self::InvalidQuery(_) => "Invalid query parameters",
            Self::BodyUnavailable | Self::BodyRead(_) => "Could not read request body",
            Self::BodyTooLarge { .. } => "Request body too large",
            Self::InvalidText => "Request body is not UTF-8",
            Self::InvalidJson(_) => "Invalid JSON body",
            Self::InvalidForm(_) => "Invalid form body",
        }
    }
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())?;
        match self {
            Self::InvalidQuery(detail)
            | Self::BodyRead(detail)
            | Self::InvalidJson(detail)
            | Self::InvalidForm(detail) => write!(f, ": {detail}"),
            Self::BodyTooLarge { limit } => write!(f, ": maximum {limit} bytes"),
            _ => Ok(()),
        }
    }
}

impl std::error::Error for RequestError {}
