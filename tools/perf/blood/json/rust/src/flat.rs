//! The grammar of the shipped `Parser` in the shape of the Blood port (`lapjson.blood`): no
//! allocation, every channel is written straight into the caller's buffers.
use super::Out;
use std::collections::HashMap;

pub struct Bad;
type Res<T> = Result<T, Bad>;

/// Unescaped bytes of a string: a range of the source, or of the free part of `text`.
#[derive(Clone, Copy)]
struct Text {
    escaped: bool,
    from: usize,
    to: usize,
}

/// `F` is the way to numbers: 0 the token and `fast-float2`, 1 the token and `simd::parse`, 2 one pass
/// (`simd::direct`) before 1.
struct Flat<'a, const F: u8> {
    src: &'a [u8],
    numeric: &'a [u8],
    dict: &'a [u8],
}

pub fn run<const F: u8>(src: &[u8], numeric: &[u8], dict: &[u8], out: &mut Out) -> i64 {
    match (Flat::<F> { src, numeric, dict }).document(out) {
        Ok(()) => out.rows as i64,
        Err(Bad) => -1,
    }
}

fn has(names: &[u8], key: &[u8]) -> bool {
    !key.is_empty() && names.split(|&b| b == b'\n').any(|name| name == key)
}

#[inline]
fn at(src: &[u8], pos: usize) -> u8 {
    // 0 is no token of JSON: the end of the input is refused like a wrong byte.
    src.get(pos).copied().unwrap_or(0)
}

/// Equal bytes, compared in a loop as in the Blood port.
#[inline(always)]
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x == y)
}

#[inline]
fn skip_ws(src: &[u8], mut pos: usize) -> usize {
    while matches!(at(src, pos), b' ' | b'\n' | b'\r' | b'\t') {
        pos += 1;
    }
    pos
}

/// End of the number token at `pos`, and whether it holds only a sign and digits.
#[inline]
fn number_end(src: &[u8], start: usize) -> Res<(usize, bool)> {
    let mut pos = start;
    let mut is_int = true;
    if at(src, pos) == b'-' {
        pos += 1;
    }
    let digits = pos;
    loop {
        match at(src, pos) {
            b'0'..=b'9' => pos += 1,
            b'.' | b'e' | b'E' | b'+' | b'-' => {
                is_int = false;
                pos += 1;
            }
            _ => break,
        }
    }
    if pos == digits {
        return Err(Bad);
    }
    Ok((pos, is_int))
}

/// The value of a sign and digits; `None` when it does not fit.
#[inline]
fn int_value(token: &[u8]) -> Option<i64> {
    let (negative, digits) = match token {
        [b'-', rest @ ..] => (true, rest),
        rest => (false, rest),
    };
    if digits.len() > 18 {
        return std::str::from_utf8(token).ok()?.parse().ok();
    }
    let value = digits.iter().fold(0i64, |v, &b| v.wrapping_mul(10).wrapping_add((b.wrapping_sub(b'0')) as i64));
    Some(if negative { -value } else { value })
}

impl<const F: u8> Flat<'_, F> {
    #[inline]
    fn float(token: &[u8]) -> Res<f64> {
        if F > 0 { crate::simd::parse(token).ok_or(Bad) } else { fast_float2::parse(token).map_err(|_| Bad) }
    }

    /// The string whose opening quote is before `start`; returns it and the position after it.
    #[inline]
    fn string(&self, start: usize, out: &mut Out) -> Res<(Text, usize)> {
        let mut pos = start;
        loop {
            match self.src.get(pos) {
                None => return Err(Bad),
                Some(b'"') => return Ok((Text { escaped: false, from: start, to: pos }, pos + 1)),
                Some(b'\\') => return self.escaped(start, pos, out),
                Some(_) => pos += 1,
            }
        }
    }

    #[cold]
    fn escaped(&self, start: usize, mut pos: usize, out: &mut Out) -> Res<(Text, usize)> {
        let from = out.nt;
        let mut to = from + (pos - start);
        out.text[from..to].copy_from_slice(&self.src[start..pos]);
        loop {
            let byte = *self.src.get(pos).ok_or(Bad)?;
            pos += 1;
            if byte == b'"' {
                return Ok((Text { escaped: true, from, to }, pos));
            }
            let mut put = byte;
            if byte == b'\\' {
                let esc = *self.src.get(pos).ok_or(Bad)?;
                pos += 1;
                put = match esc {
                    b'"' | b'\\' | b'/' => esc,
                    b'b' => 8,
                    b'f' => 12,
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'u' => {
                        let hex = self.src.get(pos..pos + 4).ok_or(Bad)?;
                        let hex = std::str::from_utf8(hex).map_err(|_| Bad)?;
                        let code = u32::from_str_radix(hex, 16).map_err(|_| Bad)?;
                        pos += 4;
                        let mut buf = [0u8; 4];
                        let ch = char::from_u32(code).ok_or(Bad)?.encode_utf8(&mut buf).as_bytes();
                        out.text[to..to + ch.len()].copy_from_slice(ch);
                        to += ch.len();
                        continue;
                    }
                    _ => return Err(Bad),
                };
            }
            out.text[to] = put;
            to += 1;
        }
    }

    #[inline]
    fn bytes<'b>(&'b self, t: Text, out: &'b Out) -> &'b [u8] {
        if t.escaped { &out.text[t.from..t.to] } else { &self.src[t.from..t.to] }
    }

    /// Copies a string into `text` (it is there already when it had escapes) and checks its UTF-8.
    fn keep(&self, t: Text, out: &mut Out) -> Res<(i64, i64)> {
        let (from, len) = (out.nt, t.to - t.from);
        if !t.escaped {
            out.text[from..from + len].copy_from_slice(&self.src[t.from..t.to]);
        }
        std::str::from_utf8(&out.text[from..from + len]).map_err(|_| Bad)?;
        out.nt += len;
        Ok((from as i64, len as i64))
    }

    fn keep_none(out: &mut Out) {
        let from = out.nt;
        out.text[from..from + 4].copy_from_slice(b"None");
        out.nt += 4;
        out.push_str(from as i64, 4);
    }

    /// The `count` sentinels before the first string, marked in `codes`: -1 null, -2 `"None"`.
    fn sentinels(&self, count: usize, encode: bool, out: &mut Out) {
        let first = out.nc;
        if encode && out.codes[first..first + count].contains(&-2) {
            Self::keep_none(out);
        }
        for i in first..first + count {
            if out.codes[i] == -1 {
                if !encode {
                    out.push_str(-1, 0);
                }
            } else if encode {
                out.codes[i] = 0;
            } else {
                Self::keep_none(out);
            }
        }
    }

    /// Code of a category that is not the previous one; a new one is added.
    fn category(&self, t: Text, first: usize, index: &mut Option<HashMap<Vec<u8>, i32>>, out: &mut Out) -> Res<i32> {
        let found = match index {
            Some(map) => map.get(self.bytes(t, out)).copied(),
            None => {
                let raw = self.bytes(t, out);
                (first..out.ns).find(|&i| out.str_at(i) == raw).map(|i| (i - first) as i32)
            }
        };
        if let Some(code) = found {
            return Ok(code);
        }
        let code = (out.ns - first) as i32;
        let (from, len) = self.keep(t, out)?;
        out.push_str(from, len);
        if let Some(map) = index {
            map.insert(out.str_at(out.ns - 1).to_vec(), code);
        } else if out.ns - first > 32 {
            *index = Some((first..out.ns).map(|i| (out.str_at(i).to_vec(), (i - first) as i32)).collect());
        }
        Ok(code)
    }

    /// An array whose bracket is before `pos`; returns its cells and the position after it.
    fn array(&self, start: usize, numeric: bool, encode: bool, out: &mut Out) -> Res<([i64; 5], usize)> {
        let src = self.src;
        let mut pos = skip_ws(src, start);
        if at(src, pos) == b']' {
            return Ok(([5, 0, 0, 0, 0], pos + 1));
        }
        let (i0, f0, c0, s0) = (out.ni, out.nf, out.nc, out.ns);
        let mut count = 0usize;
        // 0 ints, 1 floats, 2 strings
        let mut mode = 0u8;
        let mut numeric_seen = false;
        let mut last = -1i32;
        let mut index = None;
        loop {
            pos = skip_ws(src, pos);
            let byte = at(src, pos);
            if F == 2 && mode == 1 && (byte == b'-' || byte.is_ascii_digit()) {
                if let Some((value, end)) = crate::simd::direct(src, pos) {
                    numeric_seen = true;
                    out.floats[f0 + count] = value;
                    count += 1;
                    pos = skip_ws(src, end);
                    match at(src, pos) {
                        b',' => pos += 1,
                        b']' => break,
                        _ => return Err(Bad),
                    }
                    continue;
                }
            } else if F == 2 && mode == 0 && (byte == b'-' || byte.is_ascii_digit()) {
                if let Some((value, end)) = crate::simd::direct_int(src, pos) {
                    numeric_seen = true;
                    out.ints[i0 + count] = value;
                    count += 1;
                    pos = skip_ws(src, end);
                    match at(src, pos) {
                        b',' => pos += 1,
                        b']' => break,
                        _ => return Err(Bad),
                    }
                    continue;
                }
            }
            if byte == b'-' || byte.is_ascii_digit() {
                let (end, is_int) = number_end(src, pos)?;
                let token = &src[pos..end];
                pos = end;
                numeric_seen = true;
                if mode == 1 {
                    out.floats[f0 + count] = Self::float(token)?;
                } else if mode == 0 {
                    match if is_int { int_value(token) } else { None } {
                        Some(value) => out.ints[i0 + count] = value,
                        None => {
                            out.widen(i0, f0, count);
                            mode = 1;
                            out.floats[f0 + count] = Self::float(token)?;
                        }
                    }
                } else {
                    return Err(Bad);
                }
            } else if byte == b'"' {
                let (text, end) = self.string(pos + 1, out)?;
                pos = end;
                if mode == 2 && encode {
                    let raw = self.bytes(text, out);
                    if last < 0 || !same(out.str_at(s0 + last as usize), raw) {
                        last = self.category(text, s0, &mut index, out)?;
                    }
                    out.codes[c0 + count] = last;
                } else if mode == 2 {
                    let (from, len) = self.keep(text, out)?;
                    out.push_str(from, len);
                } else if same(self.bytes(text, out), b"None") {
                    if mode == 0 {
                        out.widen(i0, f0, count);
                        mode = 1;
                    }
                    if !numeric_seen {
                        out.codes[c0 + count] = -2;
                    }
                    out.floats[f0 + count] = f64::NAN;
                } else {
                    if numeric_seen {
                        return Err(Bad);
                    }
                    // The escaped bytes lie in the free part of `text`: keep them behind "None".
                    let mut text = text;
                    if text.escaped {
                        out.text.copy_within(text.from..text.to, text.from + 4 * count);
                        text.from += 4 * count;
                        text.to += 4 * count;
                    }
                    self.sentinels(count, encode, out);
                    if text.escaped {
                        let from = out.nt;
                        out.text.copy_within(text.from..text.to, from);
                        text = Text { escaped: true, from, to: from + (text.to - text.from) };
                    }
                    mode = 2;
                    if encode {
                        last = self.category(text, s0, &mut index, out)?;
                        out.codes[c0 + count] = last;
                    } else {
                        let (from, len) = self.keep(text, out)?;
                        out.push_str(from, len);
                    }
                }
            } else if byte == b'n' && src[pos..].starts_with(b"null") {
                pos += 4;
                if mode == 2 {
                    if encode {
                        out.codes[c0 + count] = -1;
                    } else {
                        out.push_str(-1, 0);
                    }
                } else {
                    if mode == 0 {
                        out.widen(i0, f0, count);
                        mode = 1;
                    }
                    if !numeric_seen {
                        out.codes[c0 + count] = -1;
                    }
                    out.floats[f0 + count] = f64::NAN;
                }
            } else {
                return Err(Bad);
            }
            count += 1;
            pos = skip_ws(src, pos);
            match at(src, pos) {
                b',' => pos += 1,
                b']' => break,
                _ => return Err(Bad),
            }
        }
        if mode == 1 && !numeric_seen && !numeric {
            self.sentinels(count, encode, out);
            mode = 2;
        }
        let n = count as i64;
        let cells = match mode {
            0 => {
                out.ni += count;
                [1, i0 as i64, n, 0, 0]
            }
            1 => {
                out.nf += count;
                [2, f0 as i64, n, 0, 0]
            }
            _ if encode => {
                out.nc += count;
                [3, c0 as i64, n, s0 as i64, (out.ns - s0) as i64]
            }
            _ => [4, 0, 0, s0 as i64, n],
        };
        Ok((cells, pos + 1))
    }

    fn literal(&self, pos: usize, word: &[u8]) -> Res<usize> {
        if self.src[pos..].starts_with(word) { Ok(pos + word.len()) } else { Err(Bad) }
    }

    fn scalar(&self, pos: usize, out: &mut Out) -> Res<([i64; 5], usize)> {
        match at(self.src, pos) {
            b'"' => {
                let (text, end) = self.string(pos + 1, out)?;
                let (from, len) = self.keep(text, out)?;
                Ok(([6, from, len, 0, 0], end))
            }
            b't' => Ok(([9, 1, 0, 0, 0], self.literal(pos, b"true")?)),
            b'f' => Ok(([9, 0, 0, 0, 0], self.literal(pos, b"false")?)),
            b'n' => Ok(([10, 0, 0, 0, 0], self.literal(pos, b"null")?)),
            b'-' | b'0'..=b'9' => {
                let (end, is_int) = number_end(self.src, pos)?;
                let token = &self.src[pos..end];
                if let (true, Some(value)) = (is_int, int_value(token)) {
                    return Ok(([7, value, 0, 0, 0], end));
                }
                Ok(([8, Self::float(token)?.to_bits() as i64, 0, 0, 0], end))
            }
            _ => Err(Bad),
        }
    }

    /// The members of an object whose brace is before `pos`; returns the position after it.
    fn object(&self, start: usize, parent: i64, out: &mut Out) -> Res<usize> {
        let src = self.src;
        let mut pos = skip_ws(src, start);
        if at(src, pos) == b'}' {
            return Ok(pos + 1);
        }
        loop {
            pos = skip_ws(src, pos);
            if at(src, pos) != b'"' {
                return Err(Bad);
            }
            let (text, end) = self.string(pos + 1, out)?;
            let (key_at, key_len) = self.keep(text, out)?;
            pos = skip_ws(src, end);
            if at(src, pos) != b':' {
                return Err(Bad);
            }
            pos = skip_ws(src, pos + 1);
            let row = out.rows;
            out.rows += 1;
            let mut cells = [0i64; 5];
            match at(src, pos) {
                b'{' => pos = self.object(pos + 1, row as i64, out)?,
                b'[' => {
                    let key = &out.text[key_at as usize..(key_at + key_len) as usize];
                    let (numeric, encode) = (has(self.numeric, key), has(self.dict, key));
                    (cells, pos) = self.array(pos + 1, numeric, encode, out)?;
                }
                _ => (cells, pos) = self.scalar(pos, out)?,
            }
            out.row(row, key_at, key_len, cells, parent);
            pos = skip_ws(src, pos);
            match at(src, pos) {
                b',' => pos += 1,
                b'}' => return Ok(pos + 1),
                _ => return Err(Bad),
            }
        }
    }

    fn document(&self, out: &mut Out) -> Res<()> {
        let mut pos = skip_ws(self.src, 0);
        if at(self.src, pos) != b'{' {
            return Err(Bad);
        }
        out.rows = 1;
        out.row(0, -1, -1, [0; 5], -1);
        pos = skip_ws(self.src, self.object(pos + 1, 0, out)?);
        if pos == self.src.len() { Ok(()) } else { Err(Bad) }
    }
}
