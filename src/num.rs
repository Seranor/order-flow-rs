//! Number and time formatting that matches the original's JavaScript output,
//! so the two servers can be compared field by field.

use chrono::DateTime;
use serde_json::Value;

/// Decimal string of `|x|` rounded half-up on its exact value, like JS `toFixed`
/// (Rust's own formatting rounds ties to even). Negative `decimals` round to tens, hundreds…
fn round_abs(x: f64, decimals: i32) -> String {
    let exact = format!("{:.60}", x.abs());
    let (int, frac) = exact.split_once('.').unwrap_or((&exact, ""));
    let digits: Vec<u8> = int.bytes().chain(frac.bytes()).collect();
    let cut = int.len() as i32 + decimals;
    if cut < 0 {
        return "0".into();
    }
    let cut = cut as usize;
    let mut kept: Vec<u8> = digits[..cut].to_vec();
    if digits.get(cut).is_some_and(|d| *d >= b'5') {
        let mut i = kept.len();
        loop {
            if i == 0 {
                kept.insert(0, b'1');
                break;
            }
            i -= 1;
            if kept[i] == b'9' {
                kept[i] = b'0';
            } else {
                kept[i] += 1;
                break;
            }
        }
    }
    let mut out = String::from_utf8(kept).expect("ascii digits");
    if decimals > 0 {
        out.insert(out.len() - decimals as usize, '.');
    } else {
        out.extend(std::iter::repeat_n('0', -decimals as usize));
    }
    if out.is_empty() || out.starts_with('.') {
        out.insert(0, '0');
    }
    out
}

/// `Number(x.toFixed(decimals))`; None for non-finite.
pub fn fixed(x: f64, decimals: i32) -> Option<f64> {
    let rounded: f64 = x
        .is_finite()
        .then(|| round_abs(x, decimals))?
        .parse()
        .ok()?;
    Some(if x < 0.0 && rounded != 0.0 {
        -rounded
    } else {
        rounded
    })
}

/// `Number(x.toPrecision(digits))`; None for non-finite.
pub fn sig(x: f64, digits: i32) -> Option<f64> {
    if x == 0.0 {
        return Some(0.0);
    }
    let sci = x.is_finite().then(|| format!("{x:e}"))?;
    let exponent: i32 = sci.split_once('e')?.1.parse().ok()?;
    fixed(x, digits - 1 - exponent)
}

/// Fraction → percent.
pub fn pct(x: f64, decimals: i32) -> Option<f64> {
    fixed(x * 100.0, decimals)
}

/// Dollar amounts as "$1.87B".
pub fn usd(x: f64) -> Option<String> {
    if !x.is_finite() {
        return None;
    }
    let (a, sign) = (x.abs(), if x < 0.0 { "-" } else { "" });
    let (value, decimals, unit) = match a {
        _ if a >= 1e9 => (a / 1e9, 2, "B"),
        _ if a >= 1e6 => (a / 1e6, 2, "M"),
        _ if a >= 1e3 => (a / 1e3, 1, "K"),
        _ => (a, 0, ""),
    };
    let text = round_abs(value, decimals);
    let text = text.trim_start_matches('0');
    let text = if text.is_empty() || text.starts_with('.') {
        format!("0{text}")
    } else {
        text.into()
    };
    Some(format!("{sign}${text}{unit}"))
}

/// JS `Math.round` for the non-negative values used here.
pub fn round(x: f64) -> f64 {
    (x + 0.5).floor()
}

/// JSON number, written as an integer when it is one (as JS does); null when absent.
pub fn json(x: impl Into<Option<f64>>) -> Value {
    match x.into() {
        Some(v) if v.is_finite() && v.fract() == 0.0 && v.abs() < 9e15 => Value::from(v as i64),
        Some(v) if v.is_finite() => Value::from(v),
        _ => Value::Null,
    }
}

/// "2026-12-22T02:42:04Z"; None for 0.
pub fn iso(ms: i64) -> Option<String> {
    let time = DateTime::from_timestamp_millis(ms).filter(|_| ms != 0)?;
    Some(time.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

pub fn now_ms() -> i64 {
    let since_epoch = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since_epoch.map_or(0, |d| d.as_millis() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_like_javascript() {
        assert_eq!(fixed(0.25, 1), Some(0.3)); // tie goes up, not to even
        assert_eq!(fixed(1.005, 2), Some(1.0)); // 1.005 is stored just below the tie
        assert_eq!(fixed(-2.5, 0), Some(-3.0));
        assert_eq!(fixed(99.96, 1), Some(100.0));
        assert_eq!(fixed(0.04, 1), Some(0.0));
        assert_eq!(sig(12344.5, 5), Some(12345.0));
        assert_eq!(sig(123456.0, 5), Some(123460.0));
        assert_eq!(sig(99999.6, 5), Some(100000.0));
        assert_eq!(sig(0.000123456, 5), Some(0.00012346));
        assert_eq!(sig(f64::NAN, 5), None);
        assert_eq!(usd(1_234_567.0).unwrap(), "$1.23M");
        assert_eq!(usd(-999.6).unwrap(), "-$1000");
        assert_eq!(usd(0.2).unwrap(), "$0");
        assert_eq!(usd(5e9).unwrap(), "$5.00B");
    }

    #[test]
    fn whole_numbers_have_no_fraction() {
        assert_eq!(json(12.0).to_string(), "12");
        assert_eq!(json(12.5).to_string(), "12.5");
        assert_eq!(json(None).to_string(), "null");
    }
}
