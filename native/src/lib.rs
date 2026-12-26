//! Optional native accelerators for tif1.
//!
//! `decode_telemetry(payload: bytes) -> dict` parses one `{driver}/{lap}_tel.json`
//! payload into typed numpy arrays. The JSON scan runs without the GIL, so the
//! fetch threads parse in parallel on multi-core hosts; only the final numpy
//! array construction (one memcpy per channel) needs the interpreter.
//!
//! Channel typing follows the pure-Python builder exactly:
//! - every element an integer token            -> int64 array
//! - every element a number or the "None"/null  -> float64 array (sentinels NaN)
//! - every element a sentinel, channel not in `numeric_channels`
//!                                              -> Python list of "None"/None
//! - any other string                           -> Python list of str (sentinels
//!                                                  kept as the literal "None"
//!                                                  so the Python token scan sees
//!                                                  what orjson would produce)
//! - anything else (nested arrays, booleans, ...) -> ValueError; the caller
//!   falls back to orjson for the whole payload.
//!
//! String channels named in `dict_channels` (``DriverAhead``: ~770 samples
//! per lap, a handful of distinct driver numbers) are dictionary-encoded
//! instead of materialized as one Python `str` per sample: the scan interns
//! each token into a category list and records an int32 code per sample
//! (`-1` for a JSON null; the literal `"None"` stays a category, so the
//! encoding is lossless). The interpreter then only builds the code array
//! (one memcpy) and the few category strings, and `dict_factory(codes,
//! categories)` wraps them (a `(codes, categories)` tuple without a factory).
//!
//! Nested objects (the `tel` wrapper) recurse; scalar values (`dataKey`) are
//! returned as Python objects.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use numpy::{IntoPyArray, PyArray1, PyReadonlyArray1, PyReadwriteArray1};
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

mod lz4;
mod number;
mod telcols;
mod telfile;
use pyo3::types::{PyBool, PyBytes, PyDict, PyList, PyTuple};

enum Channel {
    Ints(Vec<i64>),
    Floats(Vec<f64>),
    Strings(Vec<Option<String>>),
    Dict { codes: Vec<i32>, categories: Vec<String> },
    Empty,
}

enum Value {
    Object(Vec<(String, Value)>),
    Channel(Channel),
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Null,
}

/// Categories looked up by linear scan up to this many; beyond it a hash index
/// keeps a high-cardinality channel linear in its length.
const DICT_LINEAR_MAX: usize = 32;

/// Objects nested deeper are refused (a lap payload has two levels): the parser and
/// `to_py` recurse, and a hostile payload must not run out of stack.
const MAX_DEPTH: usize = 64;

/// Most samples a channel gets room for before they are read (a lap has 300 to 1,000);
/// a longer one grows, and a payload of many short arrays cannot ask for much.
const MAX_ROOM: usize = 1024;

/// The int samples as floats, in a vector with the same room.
fn widen(ints: &Vec<i64>) -> Vec<f64> {
    let mut floats = Vec::with_capacity(ints.capacity());
    floats.extend(ints.iter().map(|&v| v as f64));
    floats
}

/// Collects the string samples of one channel: plain owned strings, or
/// dictionary codes into first-appearance categories.
enum StrSink {
    Plain(Vec<Option<String>>),
    Dict {
        codes: Vec<i32>,
        categories: Vec<String>,
        // Code of the previous sample: consecutive samples mostly repeat.
        last: i32,
        index: Option<HashMap<Vec<u8>, i32>>,
    },
}

impl StrSink {
    fn new(encode: bool, capacity: usize) -> Self {
        if encode {
            StrSink::Dict {
                codes: Vec::with_capacity(capacity),
                categories: Vec::new(),
                last: -1,
                index: None,
            }
        } else {
            StrSink::Plain(Vec::with_capacity(capacity))
        }
    }

    #[inline]
    fn push_null(&mut self) {
        match self {
            StrSink::Plain(values) => values.push(None),
            StrSink::Dict { codes, .. } => codes.push(-1),
        }
    }

    /// Push one string sample given as its unescaped bytes.
    fn push_bytes(&mut self, raw: &[u8]) -> ParseResult<()> {
        match self {
            StrSink::Plain(values) => {
                let text = std::str::from_utf8(raw).map_err(|_| "invalid utf-8 in string")?;
                values.push(Some(text.to_owned()));
            }
            StrSink::Dict {
                codes,
                categories,
                last,
                index,
            } => {
                if *last >= 0 && categories[*last as usize].as_bytes() == raw {
                    codes.push(*last);
                    return Ok(());
                }
                let found = match index {
                    Some(map) => map.get(raw).copied(),
                    None => categories
                        .iter()
                        .position(|c| c.as_bytes() == raw)
                        .map(|i| i as i32),
                };
                let code = match found {
                    Some(code) => code,
                    None => {
                        // Equal bytes are equally valid: UTF-8 is checked once
                        // per category, not per sample.
                        let text =
                            std::str::from_utf8(raw).map_err(|_| "invalid utf-8 in string")?;
                        let code = i32::try_from(categories.len())
                            .map_err(|_| "too many categories".to_string())?;
                        categories.push(text.to_owned());
                        if let Some(map) = index {
                            map.insert(raw.to_vec(), code);
                        } else if categories.len() > DICT_LINEAR_MAX {
                            *index = Some(
                                categories
                                    .iter()
                                    .enumerate()
                                    .map(|(i, c)| (c.as_bytes().to_vec(), i as i32))
                                    .collect(),
                            );
                        }
                        code
                    }
                };
                *last = code;
                codes.push(code);
            }
        }
        Ok(())
    }

    fn into_channel(self) -> Channel {
        match self {
            StrSink::Plain(values) => Channel::Strings(values),
            StrSink::Dict {
                codes, categories, ..
            } => Channel::Dict { codes, categories },
        }
    }
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
    // Per-element flag for the array being parsed, as long as it holds only
    // sentinels: true for a JSON null, false for the "None" string.
    null_marks: Vec<bool>,
    // Objects open around `pos`.
    depth: usize,
    // Samples of the channel before: the channels of a lap are equally long, so
    // the next one gets room for exactly that many (the arrays keep their room).
    samples: usize,
}

type ParseResult<T> = Result<T, String>;

impl<'a> Parser<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Parser {
            bytes,
            pos: 0,
            null_marks: Vec::new(),
            depth: 0,
            samples: 512,
        }
    }

    #[inline]
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() && matches!(self.bytes[self.pos], b' ' | b'\n' | b'\r' | b'\t')
        {
            self.pos += 1;
        }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn expect(&mut self, byte: u8) -> ParseResult<()> {
        self.skip_ws();
        if self.peek() == Some(byte) {
            self.pos += 1;
            Ok(())
        } else {
            Err(format!("expected '{}' at {}", byte as char, self.pos))
        }
    }

    fn parse_string(&mut self) -> ParseResult<String> {
        // Called with the opening quote already consumed.
        match self.parse_string_bytes()? {
            Cow::Borrowed(raw) => std::str::from_utf8(raw)
                .map(str::to_owned)
                .map_err(|_| "invalid utf-8 in string".to_string()),
            Cow::Owned(out) => {
                String::from_utf8(out).map_err(|_| "invalid utf-8 in string".to_string())
            }
        }
    }

    /// The unescaped bytes of a string (opening quote consumed); borrowed from
    /// the payload unless the string has escapes. UTF-8 is not validated here.
    fn parse_string_bytes(&mut self) -> ParseResult<Cow<'a, [u8]>> {
        let start = self.pos;
        loop {
            match self.peek() {
                None => return Err("unterminated string".into()),
                Some(b'"') => {
                    let raw = &self.bytes[start..self.pos];
                    self.pos += 1;
                    return Ok(Cow::Borrowed(raw));
                }
                Some(b'\\') => return self.parse_escaped_string(start).map(Cow::Owned),
                Some(_) => self.pos += 1,
            }
        }
    }

    fn parse_escaped_string(&mut self, start: usize) -> ParseResult<Vec<u8>> {
        let mut out: Vec<u8> = self.bytes[start..self.pos].to_vec();
        loop {
            match self.peek() {
                None => return Err("unterminated string".into()),
                Some(b'"') => {
                    self.pos += 1;
                    return Ok(out);
                }
                Some(b'\\') => {
                    self.pos += 1;
                    let esc = self.peek().ok_or("bad escape")?;
                    self.pos += 1;
                    match esc {
                        b'"' => out.push(b'"'),
                        b'\\' => out.push(b'\\'),
                        b'/' => out.push(b'/'),
                        b'b' => out.push(8),
                        b'f' => out.push(12),
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'u' => {
                            let hex = self
                                .bytes
                                .get(self.pos..self.pos + 4)
                                .ok_or("bad unicode escape")?;
                            let code = u32::from_str_radix(
                                std::str::from_utf8(hex).map_err(|_| "bad unicode escape")?,
                                16,
                            )
                            .map_err(|_| "bad unicode escape")?;
                            self.pos += 4;
                            let ch = char::from_u32(code).ok_or("surrogate escapes unsupported")?;
                            let mut buf = [0u8; 4];
                            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                        }
                        _ => return Err("bad escape".into()),
                    }
                }
                Some(b) => {
                    out.push(b);
                    self.pos += 1;
                }
            }
        }
    }

    /// Scan a number token; returns (is_integer, token slice).
    fn number_token(&mut self) -> ParseResult<(bool, &'a [u8])> {
        let start = self.pos;
        let mut is_int = true;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        while let Some(b) = self.peek() {
            match b {
                b'0'..=b'9' => self.pos += 1,
                b'.' | b'e' | b'E' | b'+' | b'-' => {
                    is_int = false;
                    self.pos += 1;
                }
                _ => break,
            }
        }
        if self.pos == start || (self.pos == start + 1 && self.bytes[start] == b'-') {
            return Err(format!("bad number at {}", start));
        }
        Ok((is_int, &self.bytes[start..self.pos]))
    }

    fn parse_f64(token: &[u8]) -> ParseResult<f64> {
        fast_float2::parse::<f64, _>(token).map_err(|_| "bad float".to_string())
    }

    fn parse_i64(token: &[u8]) -> ParseResult<i64> {
        let text = std::str::from_utf8(token).map_err(|_| "bad int")?;
        text.parse::<i64>().map_err(|_| "int out of range".to_string())
    }

    fn parse_literal(&mut self, lit: &[u8]) -> bool {
        if self.bytes[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            true
        } else {
            false
        }
    }

    /// The sentinel-only prefix (first `count` samples) as string samples:
    /// `"None"` tokens stay the literal, JSON nulls become None.
    fn sentinel_strings(&self, count: usize, encode: bool, capacity: usize) -> ParseResult<StrSink> {
        let mut sink = StrSink::new(encode, capacity);
        for i in 0..count {
            if self.null_marks.get(i).copied().unwrap_or(false) {
                sink.push_null();
            } else {
                sink.push_bytes(b"None")?;
            }
        }
        Ok(sink)
    }

    fn parse_array(&mut self, numeric_hint: bool, encode: bool) -> ParseResult<Channel> {
        // Opening bracket consumed. Elements are typed as we go; the
        // representation widens ints -> floats -> strings, never narrows.
        let mut ints: Vec<i64> = Vec::with_capacity(self.samples);
        let mut floats: Vec<f64> = Vec::new();
        let mut strings = StrSink::new(false, 0);
        // 0 = ints, 1 = floats, 2 = strings
        let mut mode = 0u8;
        let mut count = 0usize;
        // Whether a genuine number has been seen: a run of "None"/null
        // tokens followed by a real string is a string channel whose first
        // samples are the sentinel (DriverAhead at the start of a lap).
        let mut numeric_seen = false;
        self.null_marks.clear();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(Channel::Empty);
        }
        loop {
            self.skip_ws();
            // A plain number in one pass, then its comma: nearly every sample.
            // Whatever `number` leaves goes through the token path below.
            if matches!(self.peek(), Some(b'-' | b'0'..=b'9')) {
                let end = match mode {
                    0 => number::int(self.bytes, self.pos).map(|(value, end)| {
                        ints.push(value);
                        end
                    }),
                    1 => number::float(self.bytes, self.pos).map(|(value, end)| {
                        floats.push(value);
                        end
                    }),
                    _ => None,
                };
                if let Some(end) = end {
                    self.pos = end;
                    numeric_seen = true;
                    count += 1;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => {
                            self.pos += 1;
                            continue;
                        }
                        Some(b']') => {
                            self.pos += 1;
                            break;
                        }
                        _ => return Err(format!("expected ',' or ']' at {}", self.pos)),
                    }
                }
            }
            match self.peek() {
                Some(b'"') => {
                    self.pos += 1;
                    let raw = self.parse_string_bytes()?;
                    if !numeric_seen {
                        self.null_marks.push(false);
                    }
                    if *raw == *b"None" {
                        match mode {
                            0 => {
                                floats = widen(&ints);
                                ints = Vec::new();
                                floats.push(f64::NAN);
                                mode = 1;
                            }
                            1 => floats.push(f64::NAN),
                            _ => strings.push_bytes(&raw)?,
                        }
                    } else {
                        if mode != 2 {
                            if numeric_seen {
                                // Numbers followed by a real string: the
                                // Python builder decides; not a fast path.
                                return Err("mixed numeric/string channel".into());
                            }
                            // Only sentinels so far: they were "None" tokens
                            // (null is reported as None).
                            strings = self.sentinel_strings(count, encode, count + 512)?;
                            ints = Vec::new();
                            floats = Vec::new();
                            mode = 2;
                        }
                        strings.push_bytes(&raw)?;
                    }
                }
                Some(b'n') => {
                    if !self.parse_literal(b"null") {
                        return Err("bad literal".into());
                    }
                    if !numeric_seen {
                        self.null_marks.push(true);
                    }
                    match mode {
                        0 => {
                            floats = widen(&ints);
                            ints = Vec::new();
                            floats.push(f64::NAN);
                            mode = 1;
                        }
                        1 => floats.push(f64::NAN),
                        _ => strings.push_null(),
                    }
                }
                Some(b'-') | Some(b'0'..=b'9') => {
                    let (is_int, token) = self.number_token()?;
                    numeric_seen = true;
                    match mode {
                        0 if is_int => match Self::parse_i64(token) {
                            Ok(v) => ints.push(v),
                            Err(_) => {
                                floats = widen(&ints);
                                ints = Vec::new();
                                floats.push(Self::parse_f64(token)?);
                                mode = 1;
                            }
                        },
                        0 => {
                            floats = widen(&ints);
                            ints = Vec::new();
                            floats.push(Self::parse_f64(token)?);
                            mode = 1;
                        }
                        1 => floats.push(Self::parse_f64(token)?),
                        _ => return Err("mixed numeric/string channel".into()),
                    }
                }
                Some(b'[') | Some(b'{') | Some(b't') | Some(b'f') => {
                    return Err("unsupported array element".into())
                }
                _ => return Err(format!("bad array element at {}", self.pos)),
            }
            count += 1;
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(format!("expected ',' or ']' at {}", self.pos)),
            }
        }
        self.samples = count.min(MAX_ROOM);
        if !numeric_seen && mode == 1 && !numeric_hint {
            // Every sample was a sentinel in a channel that is not numeric by
            // contract (DriverAhead on a lap with nobody ahead): hand the
            // literal tokens to Python exactly as a generic parser would.
            return Ok(self.sentinel_strings(count, encode, count)?.into_channel());
        }
        Ok(match mode {
            0 => Channel::Ints(ints),
            1 => Channel::Floats(floats),
            _ => strings.into_channel(),
        })
    }

    fn parse_value(&mut self, keys: &ChannelKeys) -> ParseResult<Value> {
        self.skip_ws();
        match self.peek() {
            Some(b'{') => {
                self.pos += 1;
                self.parse_object(keys)
            }
            Some(b'[') => {
                self.pos += 1;
                Ok(Value::Channel(self.parse_array(false, false)?))
            }
            Some(b'"') => {
                self.pos += 1;
                Ok(Value::Str(self.parse_string()?))
            }
            Some(b't') => {
                if self.parse_literal(b"true") {
                    Ok(Value::Bool(true))
                } else {
                    Err("bad literal".into())
                }
            }
            Some(b'f') => {
                if self.parse_literal(b"false") {
                    Ok(Value::Bool(false))
                } else {
                    Err("bad literal".into())
                }
            }
            Some(b'n') => {
                if self.parse_literal(b"null") {
                    Ok(Value::Null)
                } else {
                    Err("bad literal".into())
                }
            }
            Some(b'-') | Some(b'0'..=b'9') => {
                let (is_int, token) = self.number_token()?;
                if is_int {
                    match Self::parse_i64(token) {
                        Ok(v) => Ok(Value::Int(v)),
                        Err(_) => Ok(Value::Float(Self::parse_f64(token)?)),
                    }
                } else {
                    Ok(Value::Float(Self::parse_f64(token)?))
                }
            }
            _ => Err(format!("unexpected byte at {}", self.pos)),
        }
    }

    fn parse_object(&mut self, keys: &ChannelKeys) -> ParseResult<Value> {
        // Opening brace consumed.
        if self.depth == MAX_DEPTH {
            return Err("objects nested too deep".into());
        }
        self.depth += 1;
        let mut items: Vec<(String, Value)> = Vec::with_capacity(20);
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.depth -= 1;
            return Ok(Value::Object(items));
        }
        loop {
            self.expect(b'"')?;
            let key = self.parse_string()?;
            self.expect(b':')?;
            self.skip_ws();
            let value = if self.peek() == Some(b'[') {
                self.pos += 1;
                Value::Channel(
                    self.parse_array(keys.numeric.contains(&key), keys.dict.contains(&key))?,
                )
            } else {
                self.parse_value(keys)?
            };
            items.push((key, value));
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(format!("expected ',' or '}}' at {}", self.pos)),
            }
        }
        self.depth -= 1;
        Ok(Value::Object(items))
    }

    fn parse_document(&mut self, keys: &ChannelKeys) -> ParseResult<Value> {
        let value = self.parse_value(keys)?;
        self.skip_ws();
        if self.pos != self.bytes.len() {
            return Err("trailing data".into());
        }
        Ok(value)
    }
}

/// Channel names with a contract: numeric by contract (an all-sentinel
/// channel is a NaN array) and dictionary-encoded string channels.
struct ChannelKeys {
    numeric: HashSet<String>,
    dict: HashSet<String>,
}

fn to_py(py: Python<'_>, value: Value, dict_factory: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
    Ok(match value {
        Value::Object(items) => {
            let dict = PyDict::new(py);
            for (key, item) in items {
                dict.set_item(key, to_py(py, item, dict_factory)?)?;
            }
            dict.into_any().unbind()
        }
        Value::Channel(Channel::Ints(v)) => v.into_pyarray(py).into_any().unbind(),
        Value::Channel(Channel::Floats(v)) => v.into_pyarray(py).into_any().unbind(),
        Value::Channel(Channel::Strings(v)) => {
            let list = PyList::empty(py);
            for item in v {
                match item {
                    Some(text) => list.append(text)?,
                    None => list.append(py.None())?,
                }
            }
            list.into_any().unbind()
        }
        Value::Channel(Channel::Dict { codes, categories }) => {
            let codes = codes.into_pyarray(py).into_any();
            let categories = PyList::new(py, categories)?.into_any();
            match dict_factory {
                Some(factory) => factory.call1((codes, categories))?.unbind(),
                None => PyTuple::new(py, [codes, categories])?.into_any().unbind(),
            }
        }
        Value::Channel(Channel::Empty) => PyList::empty(py).into_any().unbind(),
        Value::Str(text) => text.into_pyobject(py)?.into_any().unbind(),
        Value::Int(v) => v.into_pyobject(py)?.into_any().unbind(),
        Value::Float(v) => v.into_pyobject(py)?.into_any().unbind(),
        Value::Bool(v) => PyBool::new(py, v).to_owned().into_any().unbind(),
        Value::Null => py.None(),
    })
}

/// Decode a telemetry payload into a dict whose list-valued channels are
/// numpy arrays (numeric) or Python lists (strings). String channels named in
/// ``dict_channels`` come back dictionary-encoded as
/// ``dict_factory(codes, categories)`` (int32 codes, ``-1`` for a JSON null,
/// into a first-appearance list of ``str``), or as the ``(codes, categories)``
/// tuple without a factory. Raises ``ValueError`` for anything the fast
/// scanner does not handle; callers fall back to a generic JSON parser.
#[pyfunction]
#[pyo3(signature = (payload, numeric_channels=None, dict_channels=None, dict_factory=None))]
fn decode_telemetry(
    py: Python<'_>,
    payload: &Bound<'_, PyBytes>,
    numeric_channels: Option<Vec<String>>,
    dict_channels: Option<Vec<String>>,
    dict_factory: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    let bytes = payload.as_bytes();
    let keys = ChannelKeys {
        numeric: numeric_channels.unwrap_or_default().into_iter().collect(),
        dict: dict_channels.unwrap_or_default().into_iter().collect(),
    };
    let parsed = py
        .detach(|| Parser::new(bytes).parse_document(&keys))
        .map_err(PyValueError::new_err)?;
    if !matches!(parsed, Value::Object(_)) {
        return Err(PyValueError::new_err("telemetry payload is not an object"));
    }
    to_py(py, parsed, dict_factory)
}

/// Decompress the lz4 frame ``src`` into the front of the writable buffer
/// ``dst`` and return the number of bytes written (the frame's content size).
/// The GIL is released while decoding. ``dst`` may be larger than the content
/// (the rest is left untouched). Raises ``ValueError`` when ``dst`` is too
/// small, read-only or not contiguous, for a corrupt frame, and for frame
/// features the decoder does not implement (checksums, a dictionary id);
/// callers fall back to another lz4 decoder.
#[pyfunction]
fn lz4_frame_decompress_into(
    py: Python<'_>,
    src: &Bound<'_, PyAny>,
    dst: &Bound<'_, PyAny>,
) -> PyResult<usize> {
    let src_buf = PyBuffer::<u8>::get(src)?;
    let dst_buf = PyBuffer::<u8>::get(dst)?;
    if dst_buf.readonly() {
        return Err(PyValueError::new_err("destination buffer is read-only"));
    }
    if !src_buf.is_c_contiguous() || !dst_buf.is_c_contiguous() {
        return Err(PyValueError::new_err("buffers must be contiguous"));
    }
    // Addresses, not pointers, cross into the GIL-free closure (raw pointers
    // are not Send); both exports stay alive until the buffers drop below.
    let (src_addr, src_len) = (src_buf.buf_ptr() as usize, src_buf.len_bytes());
    let (dst_addr, dst_len) = (dst_buf.buf_ptr() as usize, dst_buf.len_bytes());
    let result = py.detach(|| {
        // SAFETY: the buffer protocol exports pin both memories for the
        // lifetime of `src_buf`/`dst_buf`; `dst` is writable and contiguous.
        let src = unsafe { std::slice::from_raw_parts(src_addr as *const u8, src_len) };
        let dst = unsafe { std::slice::from_raw_parts_mut(dst_addr as *mut u8, dst_len) };
        lz4::decode_frame_into(src, dst)
    });
    drop(dst_buf);
    drop(src_buf);
    result.map_err(|e| PyValueError::new_err(e.message()))
}

/// `tel.v3` `integ` column: ``values[rows[k]] = values[prev[k]] + increments[k]``
/// moved by the zigzag ULP distance ``zigzag[k]``, row after row, in place.
/// The GIL is released. Raises ``ValueError`` for inconsistent inputs.
#[pyfunction]
fn tel_integ<'py>(
    py: Python<'py>,
    mut values: PyReadwriteArray1<'py, f64>,
    rows: PyReadonlyArray1<'py, i64>,
    prev: PyReadonlyArray1<'py, i64>,
    increments: PyReadonlyArray1<'py, f64>,
    zigzag: PyReadonlyArray1<'py, u64>,
) -> PyResult<()> {
    let values = values.as_slice_mut()?;
    let (rows, prev) = (rows.as_slice()?, prev.as_slice()?);
    let (increments, zigzag) = (increments.as_slice()?, zigzag.as_slice()?);
    py.detach(|| telcols::integ(values, rows, prev, increments, zigzag))
        .map_err(PyValueError::new_err)
}

/// `tel.v3` `ahead` (``DistanceToDriverAhead`` at the car rows):
/// ``values[rows[k]] = ((values[prev[k]] + distance[prev[k]]) + increments[k])
/// - distance[rows[k]]`` moved by the zigzag ULP distance ``zigzag[k]``, row
/// after row, in place. The GIL is released. Raises ``ValueError`` for
/// inconsistent inputs.
#[pyfunction]
fn tel_ahead<'py>(
    py: Python<'py>,
    mut values: PyReadwriteArray1<'py, f64>,
    rows: PyReadonlyArray1<'py, i64>,
    prev: PyReadonlyArray1<'py, i64>,
    increments: PyReadonlyArray1<'py, f64>,
    distance: PyReadonlyArray1<'py, f64>,
    zigzag: PyReadonlyArray1<'py, u64>,
) -> PyResult<()> {
    let values = values.as_slice_mut()?;
    let (rows, prev) = (rows.as_slice()?, prev.as_slice()?);
    let (increments, distance, zigzag) = (increments.as_slice()?, distance.as_slice()?, zigzag.as_slice()?);
    py.detach(|| telcols::ahead(values, rows, prev, increments, distance, zigzag))
        .map_err(PyValueError::new_err)
}

/// `tel.v3` residuals: ``predicted[k]`` moved by the zigzag ULP distance
/// ``zigzag[k]``, in place. The GIL is released.
#[pyfunction]
fn tel_apply<'py>(
    py: Python<'py>,
    mut predicted: PyReadwriteArray1<'py, f64>,
    zigzag: PyReadonlyArray1<'py, u64>,
) -> PyResult<()> {
    let (predicted, zigzag) = (predicted.as_slice_mut()?, zigzag.as_slice()?);
    py.detach(|| telcols::apply(predicted, zigzag))
        .map_err(PyValueError::new_err)
}

/// `tel.v3` `interp` column: ``values[rows[k]]`` = numpy.interp's formula
/// between the anchor rows ``j0[k]`` and ``j1[k]`` over ``dates``, moved by
/// ``zigzag[k]`` ULPs, in place. The GIL is released.
#[pyfunction]
fn tel_interp<'py>(
    py: Python<'py>,
    mut values: PyReadwriteArray1<'py, f64>,
    dates: PyReadonlyArray1<'py, f64>,
    rows: PyReadonlyArray1<'py, i64>,
    j0: PyReadonlyArray1<'py, i64>,
    j1: PyReadonlyArray1<'py, i64>,
    zigzag: PyReadonlyArray1<'py, u64>,
) -> PyResult<()> {
    let values = values.as_slice_mut()?;
    let (dates, rows, j0) = (dates.as_slice()?, rows.as_slice()?, j0.as_slice()?);
    let (j1, zigzag) = (j1.as_slice()?, zigzag.as_slice()?);
    py.detach(|| telcols::interp(values, dates, rows, j0, j1, zigzag))
        .map_err(PyValueError::new_err)
}

/// `tel.v3` `accx` prediction: the longitudinal acceleration per lap
/// (``lap_sizes``) from ``speed`` and ``time``. The GIL is released.
#[pyfunction]
fn tel_accx<'py>(
    py: Python<'py>,
    speed: PyReadonlyArray1<'py, f64>,
    time: PyReadonlyArray1<'py, f64>,
    lap_sizes: PyReadonlyArray1<'py, i64>,
) -> PyResult<Bound<'py, PyArray1<f64>>> {
    let (speed, time, sizes) = (speed.as_slice()?, time.as_slice()?, lap_sizes.as_slice()?);
    let out = py
        .detach(|| telcols::accx(speed, time, sizes))
        .map_err(PyValueError::new_err)?;
    Ok(out.into_pyarray(py))
}

/// `tel.v3` `lat` prediction: the lateral (``other`` = y) or vertical
/// (``other`` = z) acceleration per lap. The GIL is released.
#[pyfunction]
fn tel_lateral<'py>(
    py: Python<'py>,
    speed: PyReadonlyArray1<'py, f64>,
    x: PyReadonlyArray1<'py, f64>,
    other: PyReadonlyArray1<'py, f64>,
    distance: PyReadonlyArray1<'py, f64>,
    lap_sizes: PyReadonlyArray1<'py, i64>,
) -> PyResult<Bound<'py, PyArray1<f64>>> {
    let (speed, x, other) = (speed.as_slice()?, x.as_slice()?, other.as_slice()?);
    let (distance, sizes) = (distance.as_slice()?, lap_sizes.as_slice()?);
    let out = py
        .detach(|| telcols::lateral(speed, x, other, distance, sizes))
        .map_err(PyValueError::new_err)?;
    Ok(out.into_pyarray(py))
}

/// `tel.v3` `spline` prediction: per lap (``lap_sizes``), the quadratic
/// interpolating spline through the rows flagged in ``points`` (x =
/// ``dates``, y = ``values``) evaluated at the ascending rows ``targets``.
/// The GIL is released.
#[pyfunction]
fn tel_spline<'py>(
    py: Python<'py>,
    dates: PyReadonlyArray1<'py, f64>,
    values: PyReadonlyArray1<'py, f64>,
    points: PyReadonlyArray1<'py, bool>,
    targets: PyReadonlyArray1<'py, i64>,
    lap_sizes: PyReadonlyArray1<'py, i64>,
) -> PyResult<Bound<'py, PyArray1<f64>>> {
    let (dates, values, points) = (dates.as_slice()?, values.as_slice()?, points.as_slice()?);
    let (targets, sizes) = (targets.as_slice()?, lap_sizes.as_slice()?);
    let out = py
        .detach(|| telcols::spline(dates, values, points, targets, sizes))
        .map_err(PyValueError::new_err)?;
    Ok(out.into_pyarray(py))
}

fn json_to_py(py: Python<'_>, value: &telfile::Json) -> PyResult<Py<PyAny>> {
    use telfile::Json;
    Ok(match value {
        Json::Null => py.None(),
        Json::Bool(v) => PyBool::new(py, *v).to_owned().into_any().unbind(),
        Json::Int(v) => v.into_pyobject(py)?.into_any().unbind(),
        Json::Float(v) => v.into_pyobject(py)?.into_any().unbind(),
        Json::Str(v) => v.into_pyobject(py)?.into_any().unbind(),
        Json::Arr(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(json_to_py(py, item)?)?;
            }
            list.into_any().unbind()
        }
        Json::Obj(items) => {
            let dict = PyDict::new(py);
            for (key, item) in items {
                dict.set_item(key, json_to_py(py, item)?)?;
            }
            dict.into_any().unbind()
        }
    })
}

/// `tel.v3` driver file: the body of its zstd frame (``bytes`` or any
/// contiguous buffer) -> ``{lap: tel}``, every lap's mapping as the Python
/// decoder builds it (int64/float64 arrays, ``DriverAhead`` as
/// ``dict_factory(int32 codes, categories)``, the other values as Python
/// objects). The header, the buffers, the predictions and the residuals are
/// decoded with the GIL released; only the result objects need it. Raises
/// ``ValueError`` for anything the decoder does not take (malformed or
/// unknown layouts): the caller then runs the Python decoder, which decides.
#[pyfunction]
#[pyo3(signature = (body, dict_factory=None))]
fn tel_decode_file(
    py: Python<'_>,
    body: &Bound<'_, PyAny>,
    dict_factory: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    use telfile::Item;
    let buf = PyBuffer::<u8>::get(body)?;
    if !buf.is_c_contiguous() {
        return Err(PyValueError::new_err("body must be contiguous"));
    }
    // An address, not a pointer, crosses into the GIL-free closure; the
    // buffer export pins the memory until `buf` drops below.
    let (addr, len) = (buf.buf_ptr() as usize, buf.len_bytes());
    let decoded = py.detach(|| {
        // SAFETY: the buffer protocol export keeps `len` bytes at `addr` alive
        // and unchanged for the lifetime of `buf`.
        let bytes = unsafe { std::slice::from_raw_parts(addr as *const u8, len) };
        telfile::decode(bytes)
    });
    drop(buf);
    let file = decoded.map_err(PyValueError::new_err)?;
    let laps = file.laps().map_err(PyValueError::new_err)?;
    let out = PyDict::new(py);
    for (lap, items) in laps {
        let tel = PyDict::new(py);
        for (key, item) in items {
            let value: Py<PyAny> = match item {
                Item::Floats(values) => PyArray1::from_slice(py, values).into_any().unbind(),
                Item::Ints(values) => PyArray1::from_slice(py, values).into_any().unbind(),
                Item::Codes(codes, categories) => {
                    let codes = codes.into_pyarray(py).into_any();
                    let categories = json_to_py(py, categories)?.into_bound(py);
                    match dict_factory {
                        Some(factory) => factory.call1((codes, categories))?.unbind(),
                        None => PyTuple::new(py, [codes, categories])?.into_any().unbind(),
                    }
                }
                Item::Json(value) => json_to_py(py, value)?,
            };
            tel.set_item(key, value)?;
        }
        out.set_item(lap, tel)?;
    }
    Ok(out.into_any().unbind())
}

// The decoder keeps no state between calls, so free-threaded interpreters
// (3.13t+) can run it without re-enabling the GIL on import.
#[pymodule(gil_used = false)]
fn tif1_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(decode_telemetry, m)?)?;
    m.add_function(wrap_pyfunction!(lz4_frame_decompress_into, m)?)?;
    m.add_function(wrap_pyfunction!(tel_integ, m)?)?;
    m.add_function(wrap_pyfunction!(tel_apply, m)?)?;
    m.add_function(wrap_pyfunction!(tel_interp, m)?)?;
    m.add_function(wrap_pyfunction!(tel_accx, m)?)?;
    m.add_function(wrap_pyfunction!(tel_lateral, m)?)?;
    m.add_function(wrap_pyfunction!(tel_spline, m)?)?;
    m.add_function(wrap_pyfunction!(tel_ahead, m)?)?;
    m.add_function(wrap_pyfunction!(tel_decode_file, m)?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(source: &[u8]) -> ParseResult<Value> {
        let keys = ChannelKeys { numeric: HashSet::new(), dict: HashSet::new() };
        Parser::new(source).parse_value(&keys)
    }

    #[test]
    fn deep_objects_are_refused() {
        let nested = |depth: usize| {
            [b"{\"a\":".repeat(depth), b"1".to_vec(), b"}".repeat(depth)].concat()
        };
        assert!(parse(&nested(MAX_DEPTH)).is_ok());
        assert!(parse(&nested(MAX_DEPTH + 1)).is_err());
        assert!(parse(&nested(1_000_000)).is_err());
        // objects side by side do not add up
        let wide = [b"{\"z\":0".to_vec(), b",\"a\":{},\"b\":{\"c\":1}".repeat(500), b"}".to_vec()];
        assert!(parse(&wide.concat()).is_ok());
    }
}
