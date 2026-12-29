//! BSON helpers: dot-path access, total ordering, matching operators.

use bson::{Bson, Document};
use std::cmp::Ordering;

#[derive(Clone, Debug)]
pub struct BsonKey(pub Bson);

impl PartialEq for BsonKey {
    fn eq(&self, other: &Self) -> bool {
        cmp_bson(Some(&self.0), Some(&other.0)) == Ordering::Equal
    }
}
impl Eq for BsonKey {}
impl PartialOrd for BsonKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for BsonKey {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_bson(Some(&self.0), Some(&other.0))
    }
}

pub fn type_rank(b: &Bson) -> u8 {
    match b {
        Bson::Null | Bson::Undefined => 1,
        Bson::Double(_) | Bson::Int32(_) | Bson::Int64(_) | Bson::Decimal128(_) => 2,
        Bson::String(_) => 3,
        Bson::Document(_) => 4,
        Bson::Array(_) => 5,
        Bson::Binary(_) => 6,
        Bson::ObjectId(_) => 7,
        Bson::Boolean(_) => 8,
        Bson::DateTime(_) => 9,
        Bson::Timestamp(_) => 10,
        Bson::RegularExpression(_) => 11,
        _ => 12,
    }
}

pub fn cmp_bson(a: Option<&Bson>, b: Option<&Bson>) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(y)) => type_rank(&Bson::Null).cmp(&type_rank(y)),
        (Some(x), None) => type_rank(x).cmp(&type_rank(&Bson::Null)),
        (Some(x), Some(y)) => cmp_bson_values(x, y),
    }
}

fn cmp_bson_values(x: &Bson, y: &Bson) -> Ordering {
    let rx = type_rank(x);
    let ry = type_rank(y);
    if rx != ry {
        return rx.cmp(&ry);
    }
    match (x, y) {
        (Bson::Double(a), Bson::Double(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
        (Bson::Int32(a), Bson::Int32(b)) => a.cmp(b),
        (Bson::Int64(a), Bson::Int64(b)) => a.cmp(b),
        (Bson::Int32(a), Bson::Int64(b)) => (*a as i64).cmp(b),
        (Bson::Int64(a), Bson::Int32(b)) => a.cmp(&(*b as i64)),
        (Bson::Double(a), b) => a.partial_cmp(&as_f64(b).unwrap_or(f64::NAN)).unwrap_or(Ordering::Equal),
        (a, Bson::Double(b)) => as_f64(a).unwrap_or(f64::NAN).partial_cmp(b).unwrap_or(Ordering::Equal),
        (Bson::String(a), Bson::String(b)) => a.cmp(b),
        (Bson::Boolean(a), Bson::Boolean(b)) => a.cmp(b),
        (Bson::DateTime(a), Bson::DateTime(b)) => a.cmp(b),
        (Bson::ObjectId(a), Bson::ObjectId(b)) => a.cmp(b),
        (Bson::Timestamp(a), Bson::Timestamp(b)) => (a.time, a.increment).cmp(&(b.time, b.increment)),
        (Bson::Binary(a), Bson::Binary(b)) => a.bytes.cmp(&b.bytes),
        (Bson::Document(a), Bson::Document(b)) => {
            let ka: Vec<&String> = a.keys().collect();
            let kb: Vec<&String> = b.keys().collect();
            match ka.cmp(&kb) {
                Ordering::Equal => {
                    for k in ka {
                        let c = cmp_bson(a.get(k), b.get(k));
                        if c != Ordering::Equal {
                            return c;
                        }
                    }
                    Ordering::Equal
                }
                other => other,
            }
        }
        (Bson::Array(a), Bson::Array(b)) => {
            for (av, bv) in a.iter().zip(b.iter()) {
                let c = cmp_bson(Some(av), Some(bv));
                if c != Ordering::Equal {
                    return c;
                }
            }
            a.len().cmp(&b.len())
        }
        (Bson::RegularExpression(a), Bson::RegularExpression(b)) => {
            (a.pattern.as_str(), a.options.as_str()).cmp(&(b.pattern.as_str(), b.options.as_str()))
        }
        _ => Ordering::Equal,
    }
}

pub fn as_i64(b: &Bson) -> Option<i64> {
    match b {
        Bson::Int32(n) => Some(*n as i64),
        Bson::Int64(n) => Some(*n),
        Bson::Double(n) => Some(*n as i64),
        Bson::Boolean(v) => Some(*v as i64),
        _ => None,
    }
}

pub fn as_f64(b: &Bson) -> Option<f64> {
    match b {
        Bson::Int32(n) => Some(*n as f64),
        Bson::Int64(n) => Some(*n as f64),
        Bson::Double(n) => Some(*n),
        _ => None,
    }
}

pub fn bson_type_name(v: &Bson) -> &'static str {
    match v {
        Bson::Double(_) => "double",
        Bson::String(_) => "string",
        Bson::Document(_) => "object",
        Bson::Array(_) => "array",
        Bson::Boolean(_) => "bool",
        Bson::Null => "null",
        Bson::Int32(_) => "int",
        Bson::Int64(_) => "long",
        Bson::ObjectId(_) => "objectId",
        Bson::DateTime(_) => "date",
        Bson::Binary(_) => "binData",
        Bson::Timestamp(_) => "timestamp",
        Bson::RegularExpression(_) => "regex",
        _ => "unknown",
    }
}

pub fn ensure_id(doc: &mut Document) {
    if !doc.contains_key("_id") {
        doc.insert("_id", Bson::ObjectId(bson::oid::ObjectId::new()));
    }
}

pub fn get_path_value(doc: &Document, path: &str) -> Option<Bson> {
    let parts: Vec<&str> = path.split('.').collect();
    let mut current = Bson::Document(doc.clone());
    for part in parts {
        match current {
            Bson::Document(d) => current = d.get(part)?.clone(),
            Bson::Array(arr) => {
                let idx: usize = part.parse().ok()?;
                current = arr.get(idx)?.clone();
            }
            _ => return None,
        }
    }
    Some(current)
}

pub fn get_path_values(doc: &Document, path: &str) -> Vec<Option<Bson>> {
    let parts: Vec<&str> = path.split('.').collect();
    get_path_values_inner(Bson::Document(doc.clone()), &parts)
}

fn get_path_values_inner(current: Bson, parts: &[&str]) -> Vec<Option<Bson>> {
    if parts.is_empty() {
        return vec![Some(current)];
    }
    let key = parts[0];
    let rest = &parts[1..];
    match current {
        Bson::Document(doc) => match doc.get(key) {
            Some(v) => get_path_values_inner(v.clone(), rest),
            None => vec![None],
        },
        Bson::Array(arr) => {
            if let Ok(idx) = key.parse::<usize>() {
                return match arr.get(idx) {
                    Some(v) => get_path_values_inner(v.clone(), rest),
                    None => vec![None],
                };
            }
            let mut out = Vec::new();
            for item in arr {
                if let Bson::Document(d) = item {
                    if let Some(v) = d.get(key) {
                        out.extend(get_path_values_inner(v.clone(), rest));
                    }
                }
            }
            if out.is_empty() {
                vec![None]
            } else {
                out
            }
        }
        _ => vec![None],
    }
}

pub fn set_path(doc: &mut Document, path: &str, value: Bson) {
    let parts: Vec<&str> = path.split('.').collect();
    set_path_inner(doc, &parts, value);
}

fn set_path_inner(doc: &mut Document, parts: &[&str], value: Bson) {
    if parts.is_empty() {
        return;
    }
    if parts.len() == 1 {
        doc.insert(parts[0].to_string(), value);
        return;
    }
    let key = parts[0].to_string();
    if !doc.contains_key(&key) {
        doc.insert(key.clone(), Bson::Document(Document::new()));
    }
    if let Some(Bson::Document(child)) = doc.get_mut(&key) {
        set_path_inner(child, &parts[1..], value);
    }
}

pub fn unset_path(doc: &mut Document, path: &str) {
    let parts: Vec<&str> = path.split('.').collect();
    unset_path_inner(doc, &parts);
}

fn unset_path_inner(doc: &mut Document, parts: &[&str]) {
    if parts.is_empty() {
        return;
    }
    if parts.len() == 1 {
        doc.remove(parts[0]);
        return;
    }
    if let Some(Bson::Document(child)) = doc.get_mut(parts[0]) {
        unset_path_inner(child, &parts[1..]);
    }
}

pub fn matches_filter(doc: &Document, filter: &Document) -> bool {
    for (key, cond) in filter.iter() {
        match key.as_str() {
            "$or" => {
                if let Bson::Array(arr) = cond {
                    let any = arr
                        .iter()
                        .any(|i| i.as_document().map(|d| matches_filter(doc, d)).unwrap_or(false));
                    if !any {
                        return false;
                    }
                    continue;
                }
            }
            "$and" => {
                if let Bson::Array(arr) = cond {
                    let all = arr
                        .iter()
                        .all(|i| i.as_document().map(|d| matches_filter(doc, d)).unwrap_or(false));
                    if !all {
                        return false;
                    }
                    continue;
                }
            }
            "$nor" => {
                if let Bson::Array(arr) = cond {
                    let any = arr
                        .iter()
                        .any(|i| i.as_document().map(|d| matches_filter(doc, d)).unwrap_or(false));
                    if any {
                        return false;
                    }
                    continue;
                }
            }
            "$where" | "$comment" => continue,
            "$expr" => {
                if !crate::expr::is_truthy(&crate::expr::eval(cond, doc)) {
                    return false;
                }
                continue;
            }
            "$text" | "$jsonSchema" => continue,
            _ => {}
        }

        let values = get_path_values(doc, key);
        if let Bson::Document(ops) = cond {
            if ops.keys().any(|k| k.starts_with('$')) {
                if !matches_operators(&values, ops) {
                    return false;
                }
                continue;
            }
        }
        if !matches_eq(&values, cond) {
            return false;
        }
    }
    true
}

fn matches_eq(values: &[Option<Bson>], cond: &Bson) -> bool {
    if let Bson::RegularExpression(re) = cond {
        return values.iter().flatten().any(|v| match v {
            Bson::String(s) => regex_match(&re.pattern, &re.options, s),
            _ => false,
        });
    }
    if values.is_empty() || values.iter().all(|v| v.is_none()) {
        return cond == &Bson::Null;
    }
    for v in values.iter().flatten() {
        if v == cond {
            return true;
        }
        if let Bson::Array(arr) = v {
            if arr.contains(cond) {
                return true;
            }
        }
    }
    false
}

fn matches_operators(values: &[Option<Bson>], ops: &Document) -> bool {
    for (op, operand) in ops.iter() {
        let ok = match op.as_str() {
            "$eq" => matches_eq(values, operand),
            "$ne" => !matches_eq(values, operand),
            "$gt" => values
                .iter()
                .flatten()
                .any(|v| cmp_bson(Some(v), Some(operand)) == Ordering::Greater),
            "$gte" => values.iter().flatten().any(|v| {
                let c = cmp_bson(Some(v), Some(operand));
                c == Ordering::Greater || c == Ordering::Equal
            }),
            "$lt" => values
                .iter()
                .flatten()
                .any(|v| cmp_bson(Some(v), Some(operand)) == Ordering::Less),
            "$lte" => values.iter().flatten().any(|v| {
                let c = cmp_bson(Some(v), Some(operand));
                c == Ordering::Less || c == Ordering::Equal
            }),
            "$in" => match operand {
                Bson::Array(arr) => arr.iter().any(|a| matches_eq(values, a)),
                _ => false,
            },
            "$nin" => match operand {
                Bson::Array(arr) => !arr.iter().any(|a| matches_eq(values, a)),
                _ => false,
            },
            "$exists" => {
                let want = operand.as_bool().unwrap_or(true);
                values.iter().any(|v| v.is_some()) == want
            }
            "$all" => match operand {
                Bson::Array(arr) => arr.iter().all(|a| matches_eq(values, a)),
                _ => false,
            },
            "$size" => {
                let want = as_i64(operand).unwrap_or(-1);
                values.iter().flatten().any(|v| match v {
                    Bson::Array(a) => a.len() as i64 == want,
                    _ => false,
                })
            }
            "$type" => {
                let want = operand.as_str().unwrap_or("");
                values.iter().flatten().any(|v| bson_type_name(v) == want)
            }
            "$regex" => {
                let pattern = operand.as_str().unwrap_or("");
                let opts = ops.get_str("$options").unwrap_or("");
                values.iter().flatten().any(|v| match v {
                    Bson::String(s) => regex_match(pattern, opts, s),
                    _ => false,
                })
            }
            "$options" => true,
            "$not" => match operand {
                Bson::Document(inner) => !matches_operators(values, inner),
                Bson::RegularExpression(re) => !values.iter().flatten().any(|v| match v {
                    Bson::String(s) => regex_match(&re.pattern, &re.options, s),
                    _ => false,
                }),
                _ => true,
            },
            "$elemMatch" => match operand {
                Bson::Document(em) => values.iter().flatten().any(|v| match v {
                    Bson::Array(arr) => arr.iter().any(|item| match item {
                        Bson::Document(d) => matches_filter(d, em),
                        _ => matches_operators(&[Some(item.clone())], em),
                    }),
                    _ => false,
                }),
                _ => false,
            },
            "$mod" => match operand {
                Bson::Array(arr) if arr.len() == 2 => {
                    let d = as_i64(&arr[0]).unwrap_or(1);
                    let r = as_i64(&arr[1]).unwrap_or(0);
                    values
                        .iter()
                        .flatten()
                        .any(|v| as_i64(v).map(|n| d != 0 && n % d == r).unwrap_or(false))
                }
                _ => false,
            },
            _ => true,
        };
        if !ok {
            return false;
        }
    }
    true
}

pub fn regex_match(pattern: &str, options: &str, text: &str) -> bool {
    let mut b = regex::RegexBuilder::new(pattern);
    b.case_insensitive(options.contains('i'));
    b.multi_line(options.contains('m'));
    b.dot_matches_new_line(options.contains('s'));
    b.ignore_whitespace(options.contains('x'));
    match b.build() {
        Ok(re) => re.is_match(text),
        Err(_) => {
            let ci = options.contains('i');
            let hay = if ci { text.to_lowercase() } else { text.to_string() };
            let needle = if ci { pattern.to_lowercase() } else { pattern.to_string() };
            hay.contains(&needle)
        }
    }
}
