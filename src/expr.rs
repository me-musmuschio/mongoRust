//! Aggregation expression evaluation + projection.

use crate::bsonutil::{
    as_f64, as_i64, cmp_bson, get_path_value, set_path, unset_path,
};
use bson::{Bson, Document};
use std::cmp::Ordering;

const VAR_PREFIX: char = '\u{1}';

pub fn is_truthy(v: &Bson) -> bool {
    match v {
        Bson::Boolean(b) => *b,
        Bson::Int32(n) => *n != 0,
        Bson::Int64(n) => *n != 0,
        Bson::Double(n) => *n != 0.0,
        _ => false,
    }
}

pub fn eval(expr: &Bson, doc: &Document) -> Bson {
    match expr {
        Bson::String(s) => {
            if let Some(rest) = s.strip_prefix("$$") {
                match rest {
                    "ROOT" | "CURRENT" => Bson::Document(doc.clone()),
                    "NOW" => Bson::DateTime(bson::DateTime::now()),
                    "REMOVE" => Bson::Undefined,
                    other => eval_var(doc, other),
                }
            } else if let Some(path) = s.strip_prefix('$') {
                eval_field_path(doc, path)
            } else {
                Bson::String(s.clone())
            }
        }
        Bson::Array(arr) => Bson::Array(arr.iter().map(|e| eval(e, doc)).collect()),
        Bson::Document(d) => eval_doc(d, doc),
        other => other.clone(),
    }
}

fn eval_var(doc: &Document, rest: &str) -> Bson {
    let (first, tail) = match rest.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (rest, None),
    };
    let key = format!("{}{}", VAR_PREFIX, first);
    if let Some(v) = doc.get(&key) {
        return match tail {
            Some(t) => get_path_from_value(v, &t.split('.').collect::<Vec<_>>()).unwrap_or(Bson::Null),
            None => v.clone(),
        };
    }
    get_path_value(doc, rest).unwrap_or(Bson::Null)
}

fn get_path_from_value(value: &Bson, parts: &[&str]) -> Option<Bson> {
    if parts.is_empty() {
        return Some(value.clone());
    }
    match value {
        Bson::Document(d) => {
            let v = d.get(parts[0])?;
            get_path_from_value(v, &parts[1..])
        }
        Bson::Array(arr) => {
            if let Ok(idx) = parts[0].parse::<usize>() {
                let v = arr.get(idx)?;
                get_path_from_value(v, &parts[1..])
            } else {
                let mut out = Vec::new();
                for item in arr {
                    if let Some(v) = get_path_from_value(item, parts) {
                        out.push(v);
                    }
                }
                if out.is_empty() {
                    None
                } else {
                    Some(Bson::Array(out))
                }
            }
        }
        _ => None,
    }
}

/// Resolve a `$field.path` expression; traversing arrays yields an array of values
/// (matching MongoDB aggregation semantics).
pub fn eval_field_path(doc: &Document, path: &str) -> Bson {
    let parts: Vec<&str> = path.split('.').collect();
    let mut out = Vec::new();
    let mut saw_array = false;
    collect_field_path(Bson::Document(doc.clone()), &parts, &mut out, &mut saw_array);
    if out.is_empty() {
        Bson::Null
    } else if saw_array {
        Bson::Array(out)
    } else {
        out.into_iter().next().unwrap_or(Bson::Null)
    }
}

fn collect_field_path(cur: Bson, parts: &[&str], out: &mut Vec<Bson>, saw_array: &mut bool) {
    if parts.is_empty() {
        out.push(cur);
        return;
    }
    match cur {
        Bson::Document(d) => {
            if let Some(v) = d.get(parts[0]) {
                collect_field_path(v.clone(), &parts[1..], out, saw_array);
            }
        }
        Bson::Array(arr) => {
            if let Ok(idx) = parts[0].parse::<usize>() {
                if let Some(v) = arr.get(idx) {
                    collect_field_path(v.clone(), &parts[1..], out, saw_array);
                }
            } else {
                *saw_array = true;
                for item in arr {
                    collect_field_path(item, parts, out, saw_array);
                }
            }
        }
        _ => {}
    }
}

fn with_var(doc: &Document, name: &str, value: Bson) -> Document {
    let mut tmp = doc.clone();
    tmp.insert(format!("{}{}", VAR_PREFIX, name), value);
    tmp
}

fn eval_doc(d: &Document, doc: &Document) -> Bson {
    if d.len() == 1 {
        if let Some((k, v)) = d.iter().next() {
            if let Some(op) = k.strip_prefix('$') {
                if let Some(result) = eval_op(op, v, doc) {
                    return result;
                }
            }
        }
    }
    let mut out = Document::new();
    for (k, v) in d.iter() {
        let val = eval(v, doc);
        if val != Bson::Undefined {
            out.insert(k.clone(), val);
        }
    }
    Bson::Document(out)
}

fn args(v: &Bson, doc: &Document) -> Vec<Bson> {
    match v {
        Bson::Array(arr) => arr.iter().map(|e| eval(e, doc)).collect(),
        other => vec![eval(other, doc)],
    }
}

fn num(v: &Bson) -> Option<f64> {
    as_f64(v)
}

fn is_numeric(v: &Bson) -> bool {
    matches!(v, Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_))
}

fn numeric_result(a: &Bson, b: &Bson, f_int: fn(i64, i64) -> i64, f_flt: fn(f64, f64) -> f64) -> Bson {
    match (a, b) {
        (Bson::Int32(x), Bson::Int32(y)) => Bson::Int32(f_int(*x as i64, *y as i64) as i32),
        (Bson::Int64(_), _) | (_, Bson::Int64(_)) => Bson::Int64(f_int(as_i64(a).unwrap_or(0), as_i64(b).unwrap_or(0))),
        _ => Bson::Double(f_flt(num(a).unwrap_or(0.0), num(b).unwrap_or(0.0))),
    }
}

fn eval_op(op: &str, v: &Bson, doc: &Document) -> Option<Bson> {
    match op {
        "literal" => Some(v.clone()),
        "add" => {
            let a = args(v, doc);
            let mut acc = Bson::Int32(0);
            for x in &a {
                if let Bson::Null = x {
                    return Some(Bson::Null);
                }
                if matches!(x, Bson::String(_) | Bson::DateTime(_) | Bson::Timestamp(_)) {
                    if let (Bson::DateTime(dt), Bson::DateTime(dt2)) = (&acc, x) {
                        acc = Bson::DateTime(bson::DateTime::from_millis(dt.timestamp_millis() + dt2.timestamp_millis()));
                        continue;
                    }
                    if let (Bson::DateTime(dt), Some(n)) = (&acc, as_i64(x)) {
                        return Some(Bson::DateTime(bson::DateTime::from_millis(dt.timestamp_millis() + n)));
                    }
                    acc = x.clone();
                    continue;
                }
                acc = numeric_result(&acc, x, |p, q| p.wrapping_add(q), |p, q| p + q);
            }
            Some(acc)
        }
        "subtract" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            if let (Bson::DateTime(d1), Bson::DateTime(d2)) = (&a[0], &a[1]) {
                return Some(Bson::Int64(d1.timestamp_millis() - d2.timestamp_millis()));
            }
            if let (Bson::DateTime(dt), Some(n)) = (&a[0], as_i64(&a[1])) {
                return Some(Bson::DateTime(bson::DateTime::from_millis(dt.timestamp_millis() - n)));
            }
            Some(numeric_result(&a[0], &a[1], |p, q| p.wrapping_sub(q), |p, q| p - q))
        }
        "multiply" => {
            let a = args(v, doc);
            let mut acc = Bson::Int32(1);
            for x in &a {
                if *x == Bson::Null {
                    return Some(Bson::Null);
                }
                acc = numeric_result(&acc, x, |p, q| p.wrapping_mul(q), |p, q| p * q);
            }
            Some(acc)
        }
        "divide" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            if a.iter().any(|x| *x == Bson::Null) {
                return Some(Bson::Null);
            }
            let y = num(&a[1]).unwrap_or(0.0);
            if y == 0.0 {
                return Some(Bson::Null);
            }
            Some(Bson::Double(num(&a[0]).unwrap_or(0.0) / y))
        }
        "mod" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            if a.iter().any(|x| *x == Bson::Null) {
                return Some(Bson::Null);
            }
            Some(numeric_result(&a[0], &a[1], |p, q| if q == 0 { 0 } else { p % q }, |p, q| if q == 0.0 { 0.0 } else { p % q }))
        }
        "abs" => {
            let a = args(v, doc);
            let x = a.first()?;
            match x {
                Bson::Double(n) => Some(Bson::Double(n.abs())),
                Bson::Int32(n) => Some(Bson::Int32(n.abs())),
                Bson::Int64(n) => Some(Bson::Int64(n.abs())),
                _ => Some(Bson::Null),
            }
        }
        "ceil" | "floor" | "trunc" | "round" => {
            let a = args(v, doc);
            let x = num(a.first()?)?;
            let r = match op {
                "ceil" => x.ceil(),
                "floor" => x.floor(),
                "trunc" => x.trunc(),
                _ => {
                    let place = a.get(1).and_then(as_i64).unwrap_or(0);
                    if place == 0 {
                        round_half_even(x)
                    } else {
                        let factor = 10f64.powi(place.clamp(-20, 20) as i32);
                        round_half_even(x * factor) / factor
                    }
                }
            };
            let first = a.first().cloned().unwrap_or(Bson::Null);
            if matches!(first, Bson::Int32(_)) && matches!(op, "ceil" | "floor" | "trunc" | "round") {
                Some(Bson::Int32(r as i32))
            } else if matches!(first, Bson::Int64(_)) {
                Some(Bson::Int64(r as i64))
            } else {
                Some(Bson::Double(r))
            }
        }
        "pow" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            Some(Bson::Double(num(&a[0])?.powf(num(&a[1])?)))
        }
        "sqrt" => Some(Bson::Double(num(args(v, doc).first()?)?.sqrt())),
        "ln" => Some(Bson::Double(num(args(v, doc).first()?)?.ln())),
        "log10" => Some(Bson::Double(num(args(v, doc).first()?)?.log10())),
        "log" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            Some(Bson::Double(num(&a[0])?.log(num(&a[1])?)))
        }
        "exp" => Some(Bson::Double(num(args(v, doc).first()?)?.exp())),
        "sin" | "cos" | "tan" | "asin" | "acos" | "atan" | "sinh" | "cosh" | "tanh" | "asinh" | "acosh" | "atanh" | "degreesToRadians" | "radiansToDegrees" => {
            let x = num(args(v, doc).first()?)?;
            let r = match op {
                "sin" => x.sin(),
                "cos" => x.cos(),
                "tan" => x.tan(),
                "asin" => x.asin(),
                "acos" => x.acos(),
                "atan" => x.atan(),
                "sinh" => x.sinh(),
                "cosh" => x.cosh(),
                "tanh" => x.tanh(),
                "asinh" => x.asinh(),
                "acosh" => x.acosh(),
                "atanh" => x.atanh(),
                "degreesToRadians" => x.to_radians(),
                _ => x.to_degrees(),
            };
            Some(Bson::Double(r))
        }
        "atan2" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            Some(Bson::Double(num(&a[0])?.atan2(num(&a[1])?)))
        }
        "rand" => {
            let mut b = [0u8; 8];
            crate::auth::fill_random(&mut b);
            let x = (u64::from_le_bytes(b) >> 11) as f64 / ((1u64 << 53) as f64);
            Some(Bson::Double(x))
        }
        "concat" => {
            let a = args(v, doc);
            let mut out = String::new();
            for x in a {
                match x {
                    Bson::String(s) => out.push_str(&s),
                    Bson::Null => return Some(Bson::Null),
                    other => out.push_str(&bson_to_string(&other)),
                }
            }
            Some(Bson::String(out))
        }
        "toUpper" => {
            let a = args(v, doc);
            Some(match a.first() {
                Some(Bson::String(s)) => Bson::String(s.to_uppercase()),
                _ => Bson::Null,
            })
        }
        "toLower" => {
            let a = args(v, doc);
            Some(match a.first() {
                Some(Bson::String(s)) => Bson::String(s.to_lowercase()),
                _ => Bson::Null,
            })
        }
        "ifNull" => {
            let a = args(v, doc);
            if a.is_empty() {
                return Some(Bson::Null);
            }
            for x in &a[..a.len().saturating_sub(1)] {
                if *x != Bson::Null && *x != Bson::Undefined {
                    return Some(x.clone());
                }
            }
            Some(a.last().cloned().unwrap_or(Bson::Null))
        }
        "cond" => {
            let a = args(v, doc);
            if a.len() == 3 {
                if is_truthy(&a[0]) {
                    Some(a[1].clone())
                } else {
                    Some(a[2].clone())
                }
            } else {
                Some(Bson::Null)
            }
        }
        "switch" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            if let Some(Bson::Array(branches)) = d.get("branches") {
                for b in branches {
                    if let Some(bd) = b.as_document() {
                        let cond = bd.get("case").map(|c| eval(c, doc)).unwrap_or(Bson::Boolean(false));
                        if is_truthy(&cond) {
                            return Some(bd.get("then").map(|t| eval(t, doc)).unwrap_or(Bson::Null));
                        }
                    }
                }
            }
            Some(d.get("default").map(|t| eval(t, doc)).unwrap_or(Bson::Null))
        }
        "let" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let mut tmp = doc.clone();
            if let Some(Bson::Document(vars)) = d.get("vars") {
                for (name, expr) in vars.iter() {
                    let val = eval(expr, doc);
                    tmp.insert(format!("{}{}", VAR_PREFIX, name), val);
                }
            }
            Some(d.get("in").map(|e| eval(e, &tmp)).unwrap_or(Bson::Null))
        }
        "eq" | "ne" | "gt" | "gte" | "lt" | "lte" | "cmp" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            let ord = cmp_bson(Some(&a[0]), Some(&a[1]));
            Some(match op {
                "eq" => Bson::Boolean(ord == Ordering::Equal),
                "ne" => Bson::Boolean(ord != Ordering::Equal),
                "gt" => Bson::Boolean(ord == Ordering::Greater),
                "gte" => Bson::Boolean(ord != Ordering::Less),
                "lt" => Bson::Boolean(ord == Ordering::Less),
                "lte" => Bson::Boolean(ord != Ordering::Greater),
                _ => Bson::Int32(match ord {
                    Ordering::Less => -1,
                    Ordering::Equal => 0,
                    Ordering::Greater => 1,
                }),
            })
        }
        "and" => {
            let a = args(v, doc);
            Some(Bson::Boolean(a.iter().all(is_truthy)))
        }
        "or" => {
            let a = args(v, doc);
            Some(Bson::Boolean(a.iter().any(is_truthy)))
        }
        "not" => {
            let a = args(v, doc);
            Some(Bson::Boolean(!a.first().map(is_truthy).unwrap_or(false)))
        }
        "in" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            Some(match &a[1] {
                Bson::Array(arr) => Bson::Boolean(arr.iter().any(|x| x == &a[0])),
                _ => Bson::Boolean(false),
            })
        }
        "size" => {
            let val = eval(v, doc);
            Some(match &val {
                Bson::Array(arr) => Bson::Int32(arr.len() as i32),
                _ => Bson::Null,
            })
        }
        "isArray" => {
            let val = eval(v, doc);
            Some(Bson::Boolean(matches!(val, Bson::Array(_))))
        }
        "isNumber" => {
            let val = eval(v, doc);
            Some(Bson::Boolean(matches!(
                val,
                Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_)
            )))
        }
        "sum" | "avg" | "min" | "max" => {
            let a = args(v, doc);
            let mut nums: Vec<Bson> = Vec::new();
            for x in a {
                match x {
                    Bson::Array(arr) => {
                        for item in arr {
                            if is_numeric(&item) {
                                nums.push(item);
                            }
                        }
                    }
                    other => {
                        if is_numeric(&other) {
                            nums.push(other);
                        }
                    }
                }
            }
            match op {
                "sum" => {
                    let mut acc = Bson::Int32(0);
                    for n in &nums {
                        acc = numeric_result(&acc, n, |p, q| p.wrapping_add(q), |p, q| p + q);
                    }
                    Some(acc)
                }
                "avg" => {
                    if nums.is_empty() {
                        Some(Bson::Null)
                    } else {
                        let s: f64 = nums.iter().filter_map(as_f64).sum();
                        Some(Bson::Double(s / nums.len() as f64))
                    }
                }
                "min" => {
                    let mut best: Option<Bson> = None;
                    for n in nums {
                        if best.as_ref().map(|b| cmp_bson(Some(&n), Some(b)) == Ordering::Less).unwrap_or(true) {
                            best = Some(n);
                        }
                    }
                    Some(best.unwrap_or(Bson::Null))
                }
                _ => {
                    let mut best: Option<Bson> = None;
                    for n in nums {
                        if best.as_ref().map(|b| cmp_bson(Some(&n), Some(b)) == Ordering::Greater).unwrap_or(true) {
                            best = Some(n);
                        }
                    }
                    Some(best.unwrap_or(Bson::Null))
                }
            }
        }
        "arrayElemAt" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            let idx = as_i64(&a[1]).unwrap_or(0);
            match &a[0] {
                Bson::Array(arr) => {
                    let i = if idx < 0 { arr.len() as i64 + idx } else { idx };
                    if i < 0 {
                        Some(Bson::Null)
                    } else {
                        Some(arr.get(i as usize).cloned().unwrap_or(Bson::Null))
                    }
                }
                _ => Some(Bson::Null),
            }
        }
        "first" => {
            let a = args(v, doc);
            Some(match a.first() {
                Some(Bson::Array(arr)) => arr.first().cloned().unwrap_or(Bson::Null),
                _ => Bson::Null,
            })
        }
        "last" => {
            let a = args(v, doc);
            Some(match a.first() {
                Some(Bson::Array(arr)) => arr.last().cloned().unwrap_or(Bson::Null),
                _ => Bson::Null,
            })
        }
        "slice" => {
            let a = args(v, doc);
            let Some(Bson::Array(arr)) = a.first() else { return Some(Bson::Null) };
            let n = arr.len() as i64;
            if a.len() == 2 {
                let k = as_i64(&a[1]).unwrap_or(0);
                let out: Vec<Bson> = if k >= 0 {
                    arr.iter().take(k as usize).cloned().collect()
                } else {
                    arr.iter().skip((n + k).max(0) as usize).cloned().collect()
                };
                Some(Bson::Array(out))
            } else if a.len() >= 3 {
                let pos = as_i64(&a[1]).unwrap_or(0);
                let count = as_i64(&a[2]).unwrap_or(0);
                let start = if pos < 0 { (n + pos).max(0) } else { pos.min(n) } as usize;
                if count < 0 {
                    let end = ((arr.len() as i64) + count).max(start as i64) as usize;
                    Some(Bson::Array(arr[start..end.min(arr.len())].to_vec()))
                } else {
                    let end = (start + count as usize).min(arr.len());
                    Some(Bson::Array(arr[start..end].to_vec()))
                }
            } else {
                Some(Bson::Null)
            }
        }
        "concatArrays" => {
            let a = args(v, doc);
            let mut out = Vec::new();
            for x in a {
                match x {
                    Bson::Array(arr) => out.extend(arr),
                    Bson::Null => return Some(Bson::Null),
                    other => out.push(other),
                }
            }
            Some(Bson::Array(out))
        }
        "reverseArray" => {
            let a = vec![eval(v, doc)];
            Some(match a.first() {
                Some(Bson::Array(arr)) => {
                    let mut v = arr.clone();
                    v.reverse();
                    Bson::Array(v)
                }
                _ => Bson::Null,
            })
        }
        "indexOfArray" => {
            let a = args(v, doc);
            if a.len() < 2 {
                return Some(Bson::Null);
            }
            match &a[0] {
                Bson::Array(arr) => {
                    let start = a.get(2).and_then(as_i64).unwrap_or(0).max(0) as usize;
                    let end = a.get(3).and_then(as_i64).map(|e| e.max(0) as usize).unwrap_or(arr.len());
                    let idx = arr
                        .iter()
                        .enumerate()
                        .skip(start)
                        .take(end.saturating_sub(start))
                        .find(|(_, x)| *x == &a[1])
                        .map(|(i, _)| i as i32)
                        .unwrap_or(-1);
                    Some(Bson::Int32(idx))
                }
                _ => Some(Bson::Null),
            }
        }
        "range" => {
            let a = args(v, doc);
            if a.len() < 2 {
                return Some(Bson::Null);
            }
            let start = as_i64(&a[0]).unwrap_or(0);
            let end = as_i64(&a[1]).unwrap_or(0);
            let step = a.get(2).and_then(as_i64).unwrap_or(1);
            if step == 0 {
                return Some(Bson::Null);
            }
            let mut out = Vec::new();
            let mut cur = start;
            if step > 0 {
                while cur < end && out.len() < 1_000_000 {
                    out.push(Bson::Int32(cur as i32));
                    cur += step;
                }
            } else {
                while cur > end && out.len() < 1_000_000 {
                    out.push(Bson::Int32(cur as i32));
                    cur += step;
                }
            }
            Some(Bson::Array(out))
        }
        "zip" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let Some(Bson::Array(inputs_val)) = d.get("inputs") else { return Some(Bson::Null) };
            let mut inputs: Vec<Vec<Bson>> = Vec::new();
            for iv in inputs_val {
                match eval(iv, doc) {
                    Bson::Array(arr) => inputs.push(arr),
                    _ => return Some(Bson::Null),
                }
            }
            if inputs.is_empty() {
                return Some(Bson::Array(vec![]));
            }
            let use_longest = d.get("useLongestLength").map(|e| is_truthy(&eval(e, doc))).unwrap_or(false);
            let defaults: Vec<Bson> = match d.get("defaults") {
                Some(Bson::Array(arr)) if arr.len() == inputs.len() => arr.iter().map(|e| eval(e, doc)).collect(),
                Some(e) => match eval(e, doc) {
                    Bson::Array(arr) if arr.len() == inputs.len() => arr,
                    _ => vec![Bson::Null; inputs.len()],
                },
                None => vec![Bson::Null; inputs.len()],
            };
            let len = if use_longest {
                inputs.iter().map(|a| a.len()).max().unwrap_or(0)
            } else {
                inputs.iter().map(|a| a.len()).min().unwrap_or(0)
            };
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                let row: Vec<Bson> = inputs
                    .iter()
                    .enumerate()
                    .map(|(j, arr)| arr.get(i).cloned().unwrap_or_else(|| defaults[j].clone()))
                    .collect();
                out.push(Bson::Array(row));
            }
            Some(Bson::Array(out))
        }
        "arrayToObject" => {
            let a = vec![eval(v, doc)];
            let Some(Bson::Array(arr)) = a.first() else { return Some(Bson::Null) };
            let mut out = Document::new();
            for item in arr {
                match item {
                    Bson::Array(pair) if pair.len() == 2 => {
                        if let Bson::String(k) = &pair[0] {
                            out.insert(k.clone(), pair[1].clone());
                        }
                    }
                    Bson::Document(d) => {
                        if let (Some(Bson::String(k)), Some(val)) = (d.get("k"), d.get("v")) {
                            out.insert(k.clone(), val.clone());
                        }
                    }
                    _ => return Some(Bson::Null),
                }
            }
            Some(Bson::Document(out))
        }
        "objectToArray" => {
            let a = vec![eval(v, doc)];
            Some(match a.first() {
                Some(Bson::Document(d)) => {
                    let arr: Vec<Bson> = d
                        .iter()
                        .map(|(k, val)| Bson::Document(bson::doc! { "k": k.clone(), "v": val.clone() }))
                        .collect();
                    Bson::Array(arr)
                }
                _ => Bson::Null,
            })
        }
        "setUnion" | "setIntersection" | "setDifference" | "setEquals" | "setIsSubset" => {
            let a = args(v, doc);
            let get_set = |x: &Bson| -> Option<Vec<Bson>> {
                match x {
                    Bson::Array(arr) => {
                        let mut out: Vec<Bson> = Vec::new();
                        for item in arr {
                            if !out.contains(item) {
                                out.push(item.clone());
                            }
                        }
                        Some(out)
                    }
                    _ => None,
                }
            };
            match op {
                "setUnion" => {
                    let mut out: Vec<Bson> = Vec::new();
                    for x in &a {
                        for item in get_set(x)? {
                            if !out.contains(&item) {
                                out.push(item);
                            }
                        }
                    }
                    Some(Bson::Array(out))
                }
                "setIntersection" => {
                    if a.is_empty() {
                        return Some(Bson::Array(vec![]));
                    }
                    let first = get_set(&a[0])?;
                    let mut out = Vec::new();
                    for item in first {
                        let mut in_all = true;
                        for x in &a[1..] {
                            let s = get_set(x)?;
                            if !s.contains(&item) {
                                in_all = false;
                                break;
                            }
                        }
                        if in_all {
                            out.push(item);
                        }
                    }
                    Some(Bson::Array(out))
                }
                "setDifference" => {
                    if a.len() != 2 {
                        return Some(Bson::Null);
                    }
                    let first = get_set(&a[0])?;
                    let second = get_set(&a[1])?;
                    Some(Bson::Array(first.into_iter().filter(|x| !second.contains(x)).collect()))
                }
                "setEquals" => {
                    if a.len() < 2 {
                        return Some(Bson::Boolean(true));
                    }
                    let first = get_set(&a[0])?;
                    for x in &a[1..] {
                        let s = get_set(x)?;
                        if s.len() != first.len() || s.iter().any(|v| !first.contains(v)) {
                            return Some(Bson::Boolean(false));
                        }
                    }
                    Some(Bson::Boolean(true))
                }
                _ => {
                    if a.len() != 2 {
                        return Some(Bson::Null);
                    }
                    let first = get_set(&a[0])?;
                    let second = get_set(&a[1])?;
                    Some(Bson::Boolean(first.iter().all(|x| second.contains(x))))
                }
            }
        }
        "allElementsTrue" | "anyElementTrue" => {
            let a = vec![eval(v, doc)];
            let arr = match a.first() {
                Some(Bson::Array(arr)) => arr.clone(),
                _ => return Some(Bson::Boolean(op == "allElementsTrue")),
            };
            let flat: Vec<Bson> = if arr.len() == 1 {
                match &arr[0] {
                    Bson::Array(inner) => inner.clone(),
                    other => vec![other.clone()],
                }
            } else {
                arr
            };
            Some(Bson::Boolean(if op == "allElementsTrue" {
                flat.iter().all(is_truthy)
            } else {
                flat.iter().any(is_truthy)
            }))
        }
        "getField" => {
            let (field, input) = match v {
                Bson::Document(d) => {
                    let fv = d.get("field").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
                    let field = match fv {
                        Bson::String(s) => s,
                        _ => return Some(Bson::Null),
                    };
                    let input = d.get("input").map(|e| eval(e, doc)).unwrap_or_else(|| Bson::Document(doc.clone()));
                    (field, input)
                }
                other => {
                    let field = match eval(other, doc) {
                        Bson::String(s) => s,
                        _ => return Some(Bson::Null),
                    };
                    (field, Bson::Document(doc.clone()))
                }
            };
            Some(match input {
                Bson::Document(d) => d.get(&field).cloned().unwrap_or(Bson::Null),
                _ => Bson::Null,
            })
        }
        "setField" => {
            let d = v.as_document()?;
            let field = match d.get("field").map(|e| eval(e, doc)) {
                Some(Bson::String(s)) => s,
                _ => return Some(Bson::Null),
            };
            let input = d.get("input").map(|e| eval(e, doc)).unwrap_or_else(|| Bson::Document(doc.clone()));
            let value = d.get("value").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            Some(match input {
                Bson::Document(mut md) => {
                    if value == Bson::Undefined {
                        md.remove(&field);
                    } else {
                        md.insert(field, value);
                    }
                    Bson::Document(md)
                }
                _ => Bson::Null,
            })
        }
        "unsetField" => {
            let d = v.as_document()?;
            let field = match d.get("field").map(|e| eval(e, doc)) {
                Some(Bson::String(s)) => s,
                _ => return Some(Bson::Null),
            };
            let input = d.get("input").map(|e| eval(e, doc)).unwrap_or_else(|| Bson::Document(doc.clone()));
            Some(match input {
                Bson::Document(mut md) => {
                    md.remove(&field);
                    Bson::Document(md)
                }
                _ => Bson::Null,
            })
        }
        "split" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            match (&a[0], &a[1]) {
                (Bson::String(s), Bson::String(delim)) => {
                    if delim.is_empty() {
                        return Some(Bson::Array(s.chars().map(|c| Bson::String(c.to_string())).collect()));
                    }
                    Some(Bson::Array(s.split(delim.as_str()).map(|p| Bson::String(p.to_string())).collect()))
                }
                _ => Some(Bson::Null),
            }
        }
        "trim" | "ltrim" | "rtrim" => {
            let (input, chars): (Bson, Option<String>) = match v {
                Bson::Document(d) if d.contains_key("input") => (
                    d.get("input").map(|e| eval(e, doc)).unwrap_or(Bson::Null),
                    d.get("chars").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string())),
                ),
                other => (eval(other, doc), None),
            };
            let Bson::String(s) = input else { return Some(Bson::Null) };
            let set: Vec<char> = match chars {
                Some(c) => c.chars().collect(),
                None => vec![' ', '\t', '\n', '\r', '\u{0b}', '\u{0c}', '\u{00a0}'],
            };
            let is_ws = |c: char| set.contains(&c);
            let res = match op {
                "trim" => s.trim_matches(is_ws).to_string(),
                "ltrim" => s.trim_start_matches(is_ws).to_string(),
                _ => s.trim_end_matches(is_ws).to_string(),
            };
            Some(Bson::String(res))
        }
        "strLenCP" => {
            let a = args(v, doc);
            Some(match a.first() {
                Some(Bson::String(s)) => Bson::Int32(s.chars().count() as i32),
                _ => Bson::Null,
            })
        }
        "strLenBytes" => {
            let a = args(v, doc);
            Some(match a.first() {
                Some(Bson::String(s)) => Bson::Int32(s.len() as i32),
                _ => Bson::Null,
            })
        }
        "substrCP" | "substrBytes" | "substr" => {
            let a = args(v, doc);
            if a.len() < 3 {
                return Some(Bson::Null);
            }
            let Some(Bson::String(s)) = a.first() else { return Some(Bson::Null) };
            let start = as_i64(&a[1]).unwrap_or(0).max(0) as usize;
            let len = as_i64(&a[2]).unwrap_or(0).max(0) as usize;
            if op == "substrBytes" {
                let bytes = s.as_bytes();
                if start >= bytes.len() {
                    return Some(Bson::String(String::new()));
                }
                let end = (start + len).min(bytes.len());
                let mut st = start;
                while st < end && !s.is_char_boundary(st) {
                    st += 1;
                }
                let mut en = end;
                while en > st && !s.is_char_boundary(en) {
                    en -= 1;
                }
                Some(Bson::String(s[st..en].to_string()))
            } else {
                let chars: Vec<char> = s.chars().collect();
                if start >= chars.len() {
                    return Some(Bson::String(String::new()));
                }
                let end = (start + len).min(chars.len());
                Some(Bson::String(chars[start..end].iter().collect()))
            }
        }
        "indexOfCP" | "indexOfBytes" => {
            let a = args(v, doc);
            if a.len() < 2 {
                return Some(Bson::Null);
            }
            let (Bson::String(s), Bson::String(sub)) = (&a[0], &a[1]) else { return Some(Bson::Null) };
            if op == "indexOfBytes" {
                let start = a.get(2).and_then(as_i64).unwrap_or(0).max(0) as usize;
                let end = a.get(3).and_then(as_i64).map(|e| e.max(0) as usize).unwrap_or(s.len());
                if start > s.len() || end < start {
                    return Some(Bson::Int32(-1));
                }
                let end = end.min(s.len());
                let idx = s[start..end].find(sub.as_str()).map(|i| (i + start) as i32).unwrap_or(-1);
                return Some(Bson::Int32(idx));
            }
            let chars: Vec<char> = s.chars().collect();
            let sub_chars: Vec<char> = sub.chars().collect();
            let start = a.get(2).and_then(as_i64).unwrap_or(0).max(0) as usize;
            let end = a.get(3).and_then(as_i64).map(|e| e.max(0) as usize).unwrap_or(chars.len()).min(chars.len());
            if sub_chars.is_empty() {
                return Some(Bson::Int32(if start <= end { start as i32 } else { -1 }));
            }
            if start > end || start >= chars.len() {
                return Some(Bson::Int32(-1));
            }
            let mut found = -1i32;
            let mut i = start;
            while i + sub_chars.len() <= end {
                if chars[i..i + sub_chars.len()] == sub_chars[..] {
                    found = i as i32;
                    break;
                }
                i += 1;
            }
            Some(Bson::Int32(found))
        }
        "replaceOne" | "replaceAll" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let input = d.get("input").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            let find = d.get("find").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            let repl = d.get("replacement").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            match (input, find, repl) {
                (Bson::String(s), Bson::String(f), Bson::String(r)) => {
                    if f.is_empty() {
                        let mut out = r.clone();
                        for ch in s.chars() {
                            out.push(ch);
                            out.push_str(&r);
                        }
                        return Some(Bson::String(out));
                    }
                    let res = if op == "replaceAll" { s.replace(&f, &r) } else { s.replacen(&f, &r, 1) };
                    Some(Bson::String(res))
                }
                (Bson::Null, _, _) | (_, Bson::Null, _) | (_, _, Bson::Null) => Some(Bson::Null),
                _ => Some(Bson::Null),
            }
        }
        "strcasecmp" => {
            let a = args(v, doc);
            if a.len() != 2 {
                return Some(Bson::Null);
            }
            match (&a[0], &a[1]) {
                (Bson::String(x), Bson::String(y)) => {
                    let lx = x.to_lowercase();
                    let ly = y.to_lowercase();
                    Some(Bson::Int32(match lx.cmp(&ly) {
                        Ordering::Less => -1,
                        Ordering::Equal => 0,
                        Ordering::Greater => 1,
                    }))
                }
                _ => Some(Bson::Null),
            }
        }
        "regexMatch" | "regexFind" | "regexFindAll" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let input = d.get("input").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            let regex_val = d.get("regex").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            let options = d
                .get("options")
                .map(|e| eval(e, doc))
                .and_then(|b| match b {
                    Bson::String(s) => Some(s),
                    _ => None,
                })
                .unwrap_or_default();
            let Bson::String(text) = input else { return Some(Bson::Null) };
            let (pattern, opts) = match regex_val {
                Bson::String(p) => (p, options),
                Bson::RegularExpression(re) => (re.pattern, format!("{}{}", re.options.to_string(), options)),
                _ => return Some(Bson::Null),
            };
            let Some(re) = build_regex(&pattern, &opts) else { return Some(Bson::Null) };
            if op == "regexMatch" {
                return Some(Bson::Boolean(re.is_match(&text)));
            }
            let make_doc = |caps: regex::Captures| -> Bson {
                let m = caps.get(0).unwrap();
                let mut cd = Document::new();
                cd.insert("match", m.as_str().to_string());
                cd.insert("idx", Bson::Int32(text[..m.start()].chars().count() as i32));
                let captures: Vec<Bson> = (1..caps.len())
                    .map(|i| match caps.get(i) {
                        Some(c) => Bson::String(c.as_str().to_string()),
                        None => Bson::Null,
                    })
                    .collect();
                cd.insert("captures", Bson::Array(captures));
                Bson::Document(cd)
            };
            if op == "regexFind" {
                return Some(match re.captures(&text) {
                    Some(c) => make_doc(c),
                    None => Bson::Null,
                });
            }
            let mut out = Vec::new();
            for c in re.captures_iter(&text) {
                out.push(make_doc(c));
            }
            Some(Bson::Array(out))
        }
        "toString" => {
            let a = args(v, doc);
            Some(match a.first() {
                Some(Bson::Null) | None => Bson::Null,
                Some(x) => Bson::String(bson_to_string(x)),
            })
        }
        "toBool" => {
            let a = args(v, doc);
            Some(Bson::Boolean(a.first().map(is_truthy).unwrap_or(false)))
        }
        "toInt" | "toLong" => {
            let a = args(v, doc);
            let Some(x) = a.first() else { return Some(Bson::Null) };
            let n = match x {
                Bson::Int32(n) => *n as i64,
                Bson::Int64(n) => *n,
                Bson::Double(n) => *n as i64,
                Bson::Boolean(b) => *b as i64,
                Bson::String(s) => s.trim().parse::<i64>().ok()?,
                _ => return Some(Bson::Null),
            };
            if op == "toInt" {
                Some(Bson::Int32(n as i32))
            } else {
                Some(Bson::Int64(n))
            }
        }
        "toDouble" => {
            let a = args(v, doc);
            let Some(x) = a.first() else { return Some(Bson::Null) };
            Some(match x {
                Bson::String(s) => match s.trim().parse::<f64>() {
                    Ok(n) => Bson::Double(n),
                    Err(_) => Bson::Null,
                },
                Bson::Int32(n) => Bson::Double(*n as f64),
                Bson::Int64(n) => Bson::Double(*n as f64),
                Bson::Double(n) => Bson::Double(*n),
                Bson::Boolean(b) => Bson::Double(if *b { 1.0 } else { 0.0 }),
                Bson::DateTime(dt) => Bson::Double(dt.timestamp_millis() as f64),
                _ => Bson::Null,
            })
        }
        "toObjectId" => {
            let a = args(v, doc);
            Some(match a.first() {
                Some(Bson::ObjectId(oid)) => Bson::ObjectId(*oid),
                Some(Bson::String(s)) => match bson::oid::ObjectId::parse_str(s.trim()) {
                    Ok(oid) => Bson::ObjectId(oid),
                    Err(_) => Bson::Null,
                },
                _ => Bson::Null,
            })
        }
        "toDate" => {
            let a = args(v, doc);
            Some(match a.first() {
                Some(Bson::DateTime(dt)) => Bson::DateTime(*dt),
                Some(Bson::Timestamp(ts)) => Bson::DateTime(bson::DateTime::from_millis(ts.time as i64 * 1000)),
                Some(Bson::ObjectId(oid)) => Bson::DateTime(oid.timestamp()),
                Some(Bson::String(s)) => match parse_iso_date(s) {
                    Some(ms) => Bson::DateTime(bson::DateTime::from_millis(ms)),
                    None => Bson::Null,
                },
                Some(x) => match as_i64(x) {
                    Some(ms) => Bson::DateTime(bson::DateTime::from_millis(ms)),
                    None => Bson::Null,
                },
                None => Bson::Null,
            })
        }
        "convert" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let mut input = d.get("input").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            if input == Bson::Null {
                if let Some(on_null) = d.get("onNull") {
                    return Some(eval(on_null, doc));
                }
                return Some(Bson::Null);
            }
            let to = d.get("to").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            let as_string = match &to {
                Bson::String(s) => s.to_lowercase(),
                Bson::Int32(n) => match n {
                    1 => "double".to_string(),
                    2 => "string".to_string(),
                    7 => "objectId".to_string(),
                    8 => "bool".to_string(),
                    9 => "date".to_string(),
                    16 => "int".to_string(),
                    18 => "long".to_string(),
                    _ => String::new(),
                },
                _ => String::new(),
            };
            let conv = match as_string.as_str() {
                "int" | "long" => {
                    let target = if as_string == "int" { "toInt" } else { "toLong" };
                    eval_op(target, &Bson::String("$$__v".into()), &with_var(doc, "__v", input.clone()))
                }
                "double" => Some(match &input {
                    Bson::String(s) => s.trim().parse::<f64>().map(Bson::Double).unwrap_or(Bson::Undefined),
                    Bson::Int32(n) => Bson::Double(*n as f64),
                    Bson::Int64(n) => Bson::Double(*n as f64),
                    Bson::Double(n) => Bson::Double(*n),
                    Bson::Boolean(b) => Bson::Double(if *b { 1.0 } else { 0.0 }),
                    Bson::DateTime(dt) => Bson::Double(dt.timestamp_millis() as f64),
                    _ => Bson::Undefined,
                }),
                "string" => Some(if input == Bson::Null { Bson::Null } else { Bson::String(bson_to_string(&input)) }),
                "bool" => Some(Bson::Boolean(is_truthy(&input))),
                "date" => Some(bson_to_date(&input)),
                "objectid" | "objectId" => Some(match &input {
                    Bson::ObjectId(oid) => Bson::ObjectId(*oid),
                    Bson::String(s) => bson::oid::ObjectId::parse_str(s.trim()).map(Bson::ObjectId).unwrap_or(Bson::Undefined),
                    _ => Bson::Undefined,
                }),
                _ => Some(Bson::Undefined),
            };
            let out = conv.unwrap_or(Bson::Undefined);
            if out == Bson::Undefined {
                if let Some(on_err) = d.get("onError") {
                    input = eval(on_err, doc);
                    return Some(input);
                }
                return Some(Bson::Null);
            }
            Some(out)
        }
        "type" => {
            let a = args(v, doc);
            Some(Bson::String(
                a.first().map(crate::bsonutil::bson_type_name).unwrap_or("null").to_string(),
            ))
        }
        "mergeObjects" => {
            let a = args(v, doc);
            let mut out = Document::new();
            for x in a {
                if let Bson::Document(d) = x {
                    for (k, val) in d.iter() {
                        out.insert(k.clone(), val.clone());
                    }
                }
            }
            Some(Bson::Document(out))
        }
        "filter" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let input = eval(d.get("input").unwrap_or(&Bson::Null), doc);
            let var = d.get_str("as").unwrap_or("this");
            let cond = d.get("cond").unwrap_or(&Bson::Boolean(false));
            let limit = d.get("limit").map(|e| eval(e, doc)).and_then(|b| as_i64(&b));
            let Bson::Array(arr) = input else { return Some(Bson::Null) };
            let mut out = Vec::new();
            for item in arr {
                let tmp = with_var(doc, var, item.clone());
                if is_truthy(&eval(cond, &tmp)) {
                    out.push(item);
                    if let Some(lim) = limit {
                        if lim >= 0 && out.len() >= lim as usize {
                            break;
                        }
                    }
                }
            }
            Some(Bson::Array(out))
        }
        "map" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let input = eval(d.get("input").unwrap_or(&Bson::Null), doc);
            let var = d.get_str("as").unwrap_or("this");
            let in_expr = d.get("in").unwrap_or(&Bson::Null);
            let Bson::Array(arr) = input else { return Some(Bson::Null) };
            let mut out = Vec::new();
            for item in arr {
                let tmp = with_var(doc, var, item);
                out.push(eval(in_expr, &tmp));
            }
            Some(Bson::Array(out))
        }
        "reduce" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let input = eval(d.get("input").unwrap_or(&Bson::Null), doc);
            let Bson::Array(arr) = input else { return Some(Bson::Null) };
            let mut acc = eval(d.get("initialValue").unwrap_or(&Bson::Null), doc);
            let in_expr = d.get("in").unwrap_or(&Bson::Null);
            for item in arr {
                let tmp = with_var(&with_var(doc, "value", acc.clone()), "this", item);
                acc = eval(in_expr, &tmp);
            }
            Some(acc)
        }
        // ---------------- Date / time ----------------
        "dateToString" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let date_val = d.get("date").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            let Some(ms) = dt_millis(&date_val) else {
                if let Some(on_null) = d.get("onNull") {
                    return Some(eval(on_null, doc));
                }
                return Some(Bson::Null);
            };
            let tz = d.get("timezone").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string()));
            let offset_min = match parse_tz_offset(tz.as_deref()) {
                Some(o) => o,
                None => {
                    if let Some(on_null) = d.get("onNull") {
                        return Some(eval(on_null, doc));
                    }
                    return Some(Bson::Null);
                }
            };
            let fmt = d.get("format").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string()));
            let local = ms + offset_min * 60_000;
            let parts = date_parts_from_ms(local);
            let out = match fmt {
                Some(f) => format_date(&f, &parts, offset_min),
                None => {
                    let base = format_date("%Y-%m-%dT%H:%M:%S.%L", &parts, offset_min);
                    if tz.is_none() || offset_min == 0 {
                        format!("{}Z", base)
                    } else {
                        format!("{}{}", base, format_offset_colon(offset_min))
                    }
                }
            };
            Some(Bson::String(out))
        }
        "dateFromString" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let sval = d.get("dateString").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            let parsed = match &sval {
                Bson::String(s) => parse_iso_date_opts(s, d.get("format").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string())).as_deref()),
                Bson::Null | Bson::Undefined => {
                    if let Some(on_null) = d.get("onNull") {
                        return Some(eval(on_null, doc));
                    }
                    None
                }
                _ => None,
            };
            match parsed {
                Some(ms) => {
                    let tz = d.get("timezone").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string()));
                    let offset = parse_tz_offset(tz.as_deref()).unwrap_or(0);
                    let has_tz_in_str = match &sval {
                        Bson::String(s) => s.contains('Z') || s.contains('+') || (s.len() > 10 && s[10..].contains('-')),
                        _ => false,
                    };
                    let adjusted = if tz.is_some() && !has_tz_in_str { ms - offset * 60_000 } else { ms };
                    Some(Bson::DateTime(bson::DateTime::from_millis(adjusted)))
                }
                None => {
                    if let Some(on_err) = d.get("onError") {
                        Some(eval(on_err, doc))
                    } else {
                        Some(Bson::Null)
                    }
                }
            }
        }
        "dateToParts" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let date_val = d.get("date").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            let Some(ms) = dt_millis(&date_val) else { return Some(Bson::Null) };
            let tz = d.get("timezone").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string()));
            let offset_min = parse_tz_offset(tz.as_deref()).unwrap_or(0);
            let p = date_parts_from_ms(ms + offset_min * 60_000);
            let iso = d.get("iso8601").map(|e| is_truthy(&eval(e, doc))).unwrap_or(false);
            if iso {
                Some(Bson::Document(bson::doc! {
                    "isoWeekYear": p.iso_year as i32,
                    "isoWeek": p.iso_week as i32,
                    "isoDayOfWeek": p.iso_dow as i32,
                    "hour": p.hour as i32,
                    "minute": p.minute as i32,
                    "second": p.second as i32,
                    "millisecond": p.milli as i32,
                }))
            } else {
                Some(Bson::Document(bson::doc! {
                    "year": p.year as i32,
                    "month": p.month as i32,
                    "day": p.day as i32,
                    "hour": p.hour as i32,
                    "minute": p.minute as i32,
                    "second": p.second as i32,
                    "millisecond": p.milli as i32,
                }))
            }
        }
        "dateFromParts" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let get = |name: &str, default: i64| -> i64 {
                d.get(name).map(|e| eval(e, doc)).and_then(|b| as_i64(&b)).unwrap_or(default)
            };
            let tz = d.get("timezone").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string()));
            let offset = parse_tz_offset(tz.as_deref()).unwrap_or(0);
            let iso = d.get("isoWeekYear").is_some();
            let (year, month, day) = if iso {
                let iy = get("isoWeekYear", 1970);
                let iw = get("isoWeek", 1);
                let idow = get("isoDayOfWeek", 1);
                let jan4 = days_from_civil(iy, 1, 4);
                let jan4_dow = iso_dow_from_days(jan4);
                let week1_monday = jan4 - (jan4_dow - 1);
                let days = week1_monday + (iw - 1) * 7 + (idow - 1);
                civil_from_days(days)
            } else {
                let y = get("year", 1970);
                let m = get("month", 1);
                let day = get("day", 1);
                (y, m, day)
            };
            let total_months = year * 12 + (month - 1);
            let ny = total_months.div_euclid(12);
            let nm = total_months.rem_euclid(12) + 1;
            let base_days = days_from_civil(ny, nm, 1) + (day - 1);
            let hour = get("hour", 0);
            let minute = get("minute", 0);
            let second = get("second", 0);
            let milli = get("millisecond", 0);
            let local = base_days * 86_400_000 + hour * 3_600_000 + minute * 60_000 + second * 1000 + milli;
            Some(Bson::DateTime(bson::DateTime::from_millis(local - offset * 60_000)))
        }
        "dateAdd" | "dateSubtract" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let start = d.get("startDate").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            let Some(ms) = dt_millis(&start) else { return Some(Bson::Null) };
            let unit = d.get("unit").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string())).unwrap_or_default();
            let mut amount = d.get("amount").map(|e| eval(e, doc)).and_then(|b| as_i64(&b)).unwrap_or(0);
            if op == "dateSubtract" {
                amount = -amount;
            }
            let tz = d.get("timezone").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string()));
            let offset = parse_tz_offset(tz.as_deref()).unwrap_or(0);
            let res = add_date_unit(ms, &unit, amount, offset);
            Some(Bson::DateTime(bson::DateTime::from_millis(res)))
        }
        "dateDiff" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let start = d.get("startDate").map(|e| eval(e, doc)).and_then(|b| dt_millis(&b));
            let end = d.get("endDate").map(|e| eval(e, doc)).and_then(|b| dt_millis(&b));
            let (Some(s), Some(e)) = (start, end) else { return Some(Bson::Null) };
            let unit = d.get("unit").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string())).unwrap_or_default();
            let tz = d.get("timezone").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string()));
            let offset = parse_tz_offset(tz.as_deref()).unwrap_or(0);
            let diff = date_diff_unit(s, e, &unit, offset);
            if diff >= i32::MIN as i64 && diff <= i32::MAX as i64 {
                Some(Bson::Int32(diff as i32))
            } else {
                Some(Bson::Int64(diff))
            }
        }
        "dateTrunc" => {
            let Some(d) = v.as_document() else { return Some(Bson::Null) };
            let date_val = d.get("date").map(|e| eval(e, doc)).unwrap_or(Bson::Null);
            let Some(ms) = dt_millis(&date_val) else { return Some(Bson::Null) };
            let unit = d.get("unit").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string())).unwrap_or_default();
            let bin = d.get("binSize").map(|e| eval(e, doc)).and_then(|b| as_i64(&b)).unwrap_or(1).max(1);
            let tz = d.get("timezone").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string()));
            let offset = parse_tz_offset(tz.as_deref()).unwrap_or(0);
            let res = trunc_date_unit(ms, &unit, bin, offset);
            Some(Bson::DateTime(bson::DateTime::from_millis(res)))
        }
        "year" | "month" | "dayOfMonth" | "hour" | "minute" | "second" | "millisecond" | "dayOfWeek" | "dayOfYear" | "week" | "isoWeek" | "isoWeekYear" | "isoDayOfWeek" => {
            let date_val = match v {
                Bson::Document(d) if d.contains_key("date") => d.get("date").map(|e| eval(e, doc)).unwrap_or(Bson::Null),
                other => eval(other, doc),
            };
            let Some(ms) = dt_millis(&date_val) else {
                if let Bson::Document(d) = v {
                    if let Some(on_null) = d.get("onNull") {
                        return Some(eval(on_null, doc));
                    }
                }
                return Some(Bson::Null);
            };
            let tz = match v {
                Bson::Document(d) => d.get("timezone").map(|e| eval(e, doc)).and_then(|b| b.as_str().map(|s| s.to_string())),
                _ => None,
            };
            let offset = parse_tz_offset(tz.as_deref()).unwrap_or(0);
            let p = date_parts_from_ms(ms + offset * 60_000);
            let out = match op {
                "year" => p.year,
                "month" => p.month,
                "dayOfMonth" => p.day,
                "hour" => p.hour,
                "minute" => p.minute,
                "second" => p.second,
                "millisecond" => p.milli,
                "dayOfWeek" => p.dow + 1,
                "dayOfYear" => p.doy,
                "week" => p.week,
                "isoWeek" => p.iso_week,
                "isoWeekYear" => p.iso_year,
                _ => p.iso_dow,
            };
            Some(Bson::Int32(out as i32))
        }
        _ => None,
    }
}

fn round_half_even(x: f64) -> f64 {
    let r = x.round();
    if (x - x.trunc()).abs() == 0.5 && r % 2.0 != 0.0 {
        r - x.signum()
    } else {
        r
    }
}

fn build_regex(pattern: &str, options: &str) -> Option<regex::Regex> {
    let mut b = regex::RegexBuilder::new(pattern);
    b.case_insensitive(options.contains('i'));
    b.multi_line(options.contains('m'));
    b.dot_matches_new_line(options.contains('s'));
    b.ignore_whitespace(options.contains('x'));
    b.build().ok()
}

fn bson_to_date(b: &Bson) -> Bson {
    match b {
        Bson::DateTime(dt) => Bson::DateTime(*dt),
        Bson::Timestamp(ts) => Bson::DateTime(bson::DateTime::from_millis(ts.time as i64 * 1000)),
        Bson::ObjectId(oid) => Bson::DateTime(oid.timestamp()),
        Bson::String(s) => match parse_iso_date(s) {
            Some(ms) => Bson::DateTime(bson::DateTime::from_millis(ms)),
            None => Bson::Undefined,
        },
        x => match as_i64(x) {
            Some(ms) => Bson::DateTime(bson::DateTime::from_millis(ms)),
            None => Bson::Undefined,
        },
    }
}

fn bson_to_string(b: &Bson) -> String {
    match b {
        Bson::String(s) => s.clone(),
        Bson::Int32(n) => n.to_string(),
        Bson::Int64(n) => n.to_string(),
        Bson::Double(n) => n.to_string(),
        Bson::Boolean(v) => v.to_string(),
        Bson::ObjectId(id) => id.to_hex(),
        Bson::DateTime(dt) => dt.try_to_rfc3339_string().unwrap_or_default(),
        Bson::Null => String::new(),
        other => format!("{other:?}"),
    }
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

fn days_in_month(y: i64, m: i64) -> i64 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => if is_leap(y) { 29 } else { 28 },
        _ => 30,
    }
}

#[derive(Clone, Copy)]
struct DateParts {
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    minute: i64,
    second: i64,
    milli: i64,
    dow: i64, // 0 = Sunday
    doy: i64,
    week: i64,
    iso_year: i64,
    iso_week: i64,
    iso_dow: i64, // 1 = Monday .. 7 = Sunday
}

fn iso_dow_from_days(days: i64) -> i64 {
    let w = (days + 3).rem_euclid(7); // 0 = Monday
    w + 1
}

fn date_parts_from_ms(ms: i64) -> DateParts {
    let secs = ms.div_euclid(1000);
    let milli = ms.rem_euclid(1000);
    let days = secs.div_euclid(86400);
    let tod = secs.rem_euclid(86400);
    let (year, month, day) = civil_from_days(days);
    let dow = (days + 4).rem_euclid(7);
    let doy = days - days_from_civil(year, 1, 1) + 1;
    let week = (doy - 1 + 7 - dow) / 7;
    let iso_dow = iso_dow_from_days(days);
    let thursday = days - (iso_dow - 1) + 3;
    let (iso_year, _, _) = civil_from_days(thursday);
    let iso_week = (thursday - days_from_civil(iso_year, 1, 1)) / 7 + 1;
    DateParts {
        year,
        month,
        day,
        hour: tod / 3600,
        minute: (tod % 3600) / 60,
        second: tod % 60,
        milli,
        dow,
        doy,
        week,
        iso_year,
        iso_week,
        iso_dow,
    }
}

fn dt_millis(v: &Bson) -> Option<i64> {
    match v {
        Bson::DateTime(dt) => Some(dt.timestamp_millis()),
        Bson::Timestamp(ts) => Some(ts.time as i64 * 1000),
        Bson::ObjectId(oid) => Some(oid.timestamp().timestamp_millis()),
        _ => None,
    }
}

fn parse_tz_offset(tz: Option<&str>) -> Option<i64> {
    let Some(tz) = tz else { return Some(0) };
    let t = tz.trim();
    if t.is_empty() || t.eq_ignore_ascii_case("UTC") || t.eq_ignore_ascii_case("GMT") || t == "Z" {
        return Some(0);
    }
    let bytes = t.as_bytes();
    if bytes[0] == b'+' || bytes[0] == b'-' {
        let sign = if bytes[0] == b'-' { -1 } else { 1 };
        let rest = &t[1..];
        let (h, m): (i64, i64) = if let Some((h, m)) = rest.split_once(':') {
            (h.parse().ok()?, m.parse().ok()?)
        } else if rest.len() == 4 {
            (rest[..2].parse().ok()?, rest[2..].parse().ok()?)
        } else if rest.len() <= 2 {
            (rest.parse().ok()?, 0)
        } else {
            return None;
        };
        if !(0..=23).contains(&h) || !(0..=59).contains(&m) {
            return None;
        }
        return Some(sign * (h * 60 + m));
    }
    // Common named zones used in practice.
    match t {
        "Etc/UTC" | "Etc/GMT" => Some(0),
        "Asia/Jakarta" | "Asia/Bangkok" | "Asia/Ho_Chi_Minh" | "Asia/Saigon" => Some(7 * 60),
        "Asia/Singapore" | "Asia/Kuala_Lumpur" | "Asia/Manila" | "Asia/Shanghai" | "Asia/Hong_Kong" | "Asia/Taipei" => Some(8 * 60),
        "Asia/Tokyo" | "Asia/Seoul" => Some(9 * 60),
        "Asia/Kolkata" | "Asia/Calcutta" => Some(5 * 60 + 30),
        "Asia/Dubai" => Some(4 * 60),
        "Europe/London" => Some(0),
        "Europe/Berlin" | "Europe/Paris" | "Europe/Amsterdam" | "Europe/Madrid" | "Europe/Rome" => Some(60),
        "America/New_York" => Some(-5 * 60),
        "America/Chicago" => Some(-6 * 60),
        "America/Denver" => Some(-7 * 60),
        "America/Los_Angeles" => Some(-8 * 60),
        "Australia/Sydney" => Some(10 * 60),
        _ => None,
    }
}

fn format_offset_colon(min: i64) -> String {
    let sign = if min < 0 { '-' } else { '+' };
    let a = min.abs();
    format!("{}{:02}:{:02}", sign, a / 60, a % 60)
}

fn format_offset_plain(min: i64) -> String {
    let sign = if min < 0 { '-' } else { '+' };
    let a = min.abs();
    format!("{}{:02}{:02}", sign, a / 60, a % 60)
}

fn format_date(fmt: &str, p: &DateParts, offset_min: i64) -> String {
    const MONTHS: [&str; 12] = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
    const DAYS: [&str; 7] = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
    let mut out = String::new();
    let chars: Vec<char> = fmt.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '%' && i + 1 < chars.len() {
            let c = chars[i + 1];
            match c {
                'Y' => out.push_str(&format!("{:04}", p.year)),
                'm' => out.push_str(&format!("{:02}", p.month)),
                'd' => out.push_str(&format!("{:02}", p.day)),
                'H' => out.push_str(&format!("{:02}", p.hour)),
                'M' => out.push_str(&format!("{:02}", p.minute)),
                'S' => out.push_str(&format!("{:02}", p.second)),
                'L' => out.push_str(&format!("{:03}", p.milli)),
                'j' => out.push_str(&format!("{:03}", p.doy)),
                'w' => out.push_str(&format!("{}", p.dow + 1)),
                'u' => out.push_str(&format!("{}", p.iso_dow)),
                'U' => out.push_str(&format!("{:02}", p.week)),
                'V' => out.push_str(&format!("{:02}", p.iso_week)),
                'G' => out.push_str(&format!("{:04}", p.iso_year)),
                'z' => out.push_str(&format_offset_plain(offset_min)),
                'Z' => out.push_str(&offset_min.to_string()),
                'b' => out.push_str(&MONTHS[(p.month - 1).clamp(0, 11) as usize][..3]),
                'B' => out.push_str(MONTHS[(p.month - 1).clamp(0, 11) as usize]),
                'a' => out.push_str(&DAYS[p.dow.clamp(0, 6) as usize][..3]),
                'A' => out.push_str(DAYS[p.dow.clamp(0, 6) as usize]),
                '%' => out.push('%'),
                other => {
                    out.push('%');
                    out.push(other);
                }
            }
            i += 2;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

fn parse_uint_from(s: &str, idx: &mut usize, max_digits: usize) -> Option<i64> {
    let bytes = s.as_bytes();
    let start = *idx;
    let mut val: i64 = 0;
    let mut count = 0;
    while *idx < bytes.len() && count < max_digits && bytes[*idx].is_ascii_digit() {
        val = val * 10 + (bytes[*idx] - b'0') as i64;
        *idx += 1;
        count += 1;
    }
    if *idx == start {
        None
    } else {
        Some(val)
    }
}

fn parse_iso_date(s: &str) -> Option<i64> {
    parse_iso_date_opts(s, None)
}

fn parse_iso_date_opts(s: &str, _format: Option<&str>) -> Option<i64> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let mut idx = 0usize;
    let year = parse_uint_from(s, &mut idx, 4)?;
    if idx >= s.len() || (s.as_bytes()[idx] != b'-' && s.as_bytes()[idx] != b'/') {
        return None;
    }
    idx += 1;
    let month = parse_uint_from(s, &mut idx, 2)?;
    if idx >= s.len() || (s.as_bytes()[idx] != b'-' && s.as_bytes()[idx] != b'/') {
        return None;
    }
    idx += 1;
    let day = parse_uint_from(s, &mut idx, 2)?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let mut hour = 0i64;
    let mut minute = 0i64;
    let mut second = 0i64;
    let mut milli = 0i64;
    let mut offset_min = 0i64;
    if idx < s.len() {
        let c = s.as_bytes()[idx];
        if c == b'T' || c == b't' || c == b' ' {
            idx += 1;
            hour = parse_uint_from(s, &mut idx, 2)?;
            if idx < s.len() && s.as_bytes()[idx] == b':' {
                idx += 1;
            }
            minute = parse_uint_from(s, &mut idx, 2)?;
            if idx < s.len() && s.as_bytes()[idx] == b':' {
                idx += 1;
                second = parse_uint_from(s, &mut idx, 2)?;
                if idx < s.len() && s.as_bytes()[idx] == b'.' {
                    idx += 1;
                    let frac_start = idx;
                    let frac = parse_uint_from(s, &mut idx, 9)?;
                    let digits = idx - frac_start;
                    milli = if digits >= 3 { frac / 10i64.pow((digits - 3) as u32) } else { frac * 10i64.pow((3 - digits) as u32) };
                }
            }
            if idx < s.len() {
                let rest = &s[idx..];
                if rest.starts_with('Z') || rest.starts_with('z') {
                    idx = s.len();
                } else if rest.starts_with('+') || rest.starts_with('-') {
                    if let Some(off) = parse_tz_offset(Some(rest)) {
                        offset_min = off;
                        idx = s.len();
                    }
                }
            }
        }
    }
    let days = days_from_civil(year, month, day);
    let ms = days * 86_400_000 + hour * 3_600_000 + minute * 60_000 + second * 1000 + milli - offset_min * 60_000;
    Some(ms)
}

fn add_date_unit(ms: i64, unit: &str, amount: i64, offset_min: i64) -> i64 {
    match unit {
        "year" => add_months(ms, amount * 12, offset_min),
        "quarter" => add_months(ms, amount * 3, offset_min),
        "month" => add_months(ms, amount, offset_min),
        "week" => ms + amount * 7 * 86_400_000,
        "day" => ms + amount * 86_400_000,
        "hour" => ms + amount * 3_600_000,
        "minute" => ms + amount * 60_000,
        "second" => ms + amount * 1000,
        _ => ms + amount,
    }
}

fn add_months(ms: i64, months: i64, offset_min: i64) -> i64 {
    let local = ms + offset_min * 60_000;
    let days = local.div_euclid(86_400_000);
    let tod = local.rem_euclid(86_400_000);
    let (y, m, d) = civil_from_days(days);
    let total = y * 12 + (m - 1) + months;
    let ny = total.div_euclid(12);
    let nm = total.rem_euclid(12) + 1;
    let nd = d.min(days_in_month(ny, nm));
    let new_local = days_from_civil(ny, nm, nd) * 86_400_000 + tod;
    new_local - offset_min * 60_000
}

fn date_diff_unit(start: i64, end: i64, unit: &str, offset_min: i64) -> i64 {
    let ls = start + offset_min * 60_000;
    let le = end + offset_min * 60_000;
    match unit {
        "year" => {
            let (y1, _, _) = civil_from_days(ls.div_euclid(86_400_000));
            let (y2, _, _) = civil_from_days(le.div_euclid(86_400_000));
            y2 - y1
        }
        "quarter" => {
            let p1 = date_parts_from_ms(ls);
            let p2 = date_parts_from_ms(le);
            let m1 = p1.year * 12 + (p1.month - 1);
            let m2 = p2.year * 12 + (p2.month - 1);
            (m2 - m1) / 3
        }
        "month" => {
            let p1 = date_parts_from_ms(ls);
            let p2 = date_parts_from_ms(le);
            (p2.year - p1.year) * 12 + (p2.month - p1.month)
        }
        "week" => (le - ls) / (7 * 86_400_000),
        "day" => le.div_euclid(86_400_000) - ls.div_euclid(86_400_000),
        "hour" => (le - ls) / 3_600_000,
        "minute" => (le - ls) / 60_000,
        "second" => (le - ls) / 1000,
        _ => le - ls,
    }
}

fn trunc_date_unit(ms: i64, unit: &str, bin: i64, offset_min: i64) -> i64 {
    let local = ms + offset_min * 60_000;
    let days = local.div_euclid(86_400_000);
    let tod = local.rem_euclid(86_400_000);
    let new_local = match unit {
        "year" => {
            let (y, _, _) = civil_from_days(days);
            days_from_civil(y, 1, 1) * 86_400_000
        }
        "quarter" => {
            let (y, m, _) = civil_from_days(days);
            let qm = ((m - 1) / 3) * 3 + 1;
            days_from_civil(y, qm, 1) * 86_400_000
        }
        "month" => {
            let (y, m, _) = civil_from_days(days);
            days_from_civil(y, m, 1) * 86_400_000
        }
        "week" => {
            let d = iso_dow_from_days(days);
            (days - (d - 1)) * 86_400_000
        }
        "day" => {
            let b = bin.max(1);
            (days.div_euclid(b) * b) * 86_400_000
        }
        "hour" => {
            let step = bin.max(1) * 3_600_000;
            days * 86_400_000 + tod.div_euclid(step) * step
        }
        "minute" => {
            let step = bin.max(1) * 60_000;
            days * 86_400_000 + tod.div_euclid(step) * step
        }
        "second" => {
            let step = bin.max(1) * 1000;
            days * 86_400_000 + tod.div_euclid(step) * step
        }
        _ => {
            let b = bin.max(1);
            local.div_euclid(b) * b
        }
    };
    new_local - offset_min * 60_000
}

pub fn project(doc: &Document, proj: &Document) -> Document {
    let mut include = false;
    for (k, v) in proj.iter() {
        if k == "_id" {
            if !matches!(v, Bson::Boolean(_) | Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_)) {
                include = true;
            }
            continue;
        }
        let numeric_or_bool = matches!(v, Bson::Boolean(_) | Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_));
        if numeric_or_bool {
            if is_truthy(v) {
                include = true;
            }
        } else {
            include = true;
        }
    }
    if include {
        let mut out = Document::new();
        let include_id = match proj.get("_id") {
            Some(v) => is_truthy(v),
            None => true,
        };
        if include_id {
            if let Some(id) = doc.get("_id") {
                out.insert("_id", id.clone());
            }
        }
        for (k, v) in proj.iter() {
            if k == "_id" {
                continue;
            }
            let numeric_or_bool = matches!(v, Bson::Boolean(_) | Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_));
            if numeric_or_bool {
                if is_truthy(v) {
                    if let Some(val) = get_path_value(doc, k) {
                        set_path(&mut out, k, val);
                    }
                }
            } else {
                let val = eval(v, doc);
                if val != Bson::Undefined {
                    set_path(&mut out, k, val);
                }
            }
        }
        if let Some(id_expr) = proj.get("_id") {
            if !matches!(id_expr, Bson::Boolean(_) | Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_)) {
                let val = eval(id_expr, doc);
                if val != Bson::Undefined {
                    out.insert("_id", val);
                }
            }
        }
        out
    } else {
        let mut out = doc.clone();
        for (k, v) in proj.iter() {
            if !is_truthy(v) {
                if k == "_id" {
                    out.remove("_id");
                } else {
                    unset_path(&mut out, k);
                }
            }
        }
        out
    }
}
