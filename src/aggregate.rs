//! Aggregation pipeline execution.

use crate::bsonutil::{as_f64, as_i64, cmp_bson, get_path_value, matches_filter, set_path, unset_path};
use crate::expr::{eval, project};
use crate::storage::{Storage, StorageError, UpdateSpec};
use bson::{Bson, Document};
use std::collections::{BTreeMap, HashSet};
use std::cmp::Ordering;

fn shuffle_docs(docs: &mut [Document]) {
    if docs.len() < 2 {
        return;
    }
    for i in (1..docs.len()).rev() {
        let mut b = [0u8; 8];
        crate::auth::fill_random(&mut b);
        let j = (u64::from_le_bytes(b) % (i as u64 + 1)) as usize;
        docs.swap(i, j);
    }
}

#[derive(Clone, Copy)]
struct Ctx<'a> {
    storage: &'a Storage,
    txn: Option<i64>,
    db: &'a str,
    coll: &'a str,
}

pub fn run(
    storage: &Storage,
    txn: Option<i64>,
    db: &str,
    coll: &str,
    pipeline: &[Bson],
) -> Result<Vec<Document>, StorageError> {
    let docs = storage.find(txn, db, coll, &Document::new(), None, None, None, None)?;
    let ctx = Ctx { storage, txn, db, coll };
    run_stages(docs, Some(&ctx), pipeline)
}

fn unknown_stage(name: &str) -> StorageError {
    StorageError::new(40324, format!("Unrecognized pipeline stage name: '{name}'"))
}

fn run_stages(
    mut docs: Vec<Document>,
    ctx: Option<&Ctx>,
    pipeline: &[Bson],
) -> Result<Vec<Document>, StorageError> {
    for stage in pipeline {
        let Some(sd) = stage.as_document() else { continue };
        let Some((name, value)) = sd.iter().next() else { continue };
        match name.as_str() {
            "$match" => {
                if let Bson::Document(filter) = value {
                    docs.retain(|d| matches_filter(d, filter));
                }
            }
            "$project" => {
                if let Bson::Document(proj) = value {
                    docs = docs.iter().map(|d| project(d, proj)).collect();
                }
            }
            "$addFields" | "$set" => {
                if let Bson::Document(fields) = value {
                    docs = docs
                        .iter()
                        .map(|d| {
                            let mut nd = d.clone();
                            for (k, expr) in fields.iter() {
                                let val = eval(expr, d);
                                if val != Bson::Undefined {
                                    set_path(&mut nd, k, val);
                                }
                            }
                            nd
                        })
                        .collect();
                }
            }
            "$unset" => {
                let paths: Vec<String> = match value {
                    Bson::String(s) => vec![s.clone()],
                    Bson::Array(arr) => arr.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect(),
                    _ => vec![],
                };
                for d in docs.iter_mut() {
                    for p in &paths {
                        unset_path(d, p);
                    }
                }
            }
            "$sort" => {
                if let Bson::Document(sort_doc) = value {
                    let keys: Vec<(String, i32)> = sort_doc
                        .iter()
                        .map(|(k, v)| (k.clone(), if as_i64(v).unwrap_or(1) < 0 { -1 } else { 1 }))
                        .collect();
                    docs.sort_by(|a, b| {
                        for (k, dir) in &keys {
                            let av = get_path_value(a, k);
                            let bv = get_path_value(b, k);
                            let ord = cmp_bson(av.as_ref(), bv.as_ref());
                            if ord != Ordering::Equal {
                                return if *dir < 0 { ord.reverse() } else { ord };
                            }
                        }
                        Ordering::Equal
                    });
                }
            }
            "$limit" => {
                let n = as_i64(value).unwrap_or(0).max(0) as usize;
                if docs.len() > n {
                    docs.truncate(n);
                }
            }
            "$skip" => {
                let n = as_i64(value).unwrap_or(0).max(0) as usize;
                if n >= docs.len() {
                    docs.clear();
                } else {
                    docs = docs.split_off(n);
                }
            }
            "$count" => {
                let field = value.as_str().unwrap_or("count").to_string();
                let n = docs.len() as i32;
                docs = vec![bson::doc! { field: n }];
            }
            "$unwind" => {
                docs = unwind(docs, value);
            }
            "$group" => {
                if let Bson::Document(group) = value {
                    docs = group_docs(docs, group);
                }
            }
            "$lookup" => {
                if let Bson::Document(lookup) = value {
                    let c = ctx.ok_or_else(|| StorageError::new(1, "$lookup requires a collection context"))?;
                    docs = lookup_docs(c, docs, lookup)?;
                }
            }
            "$graphLookup" => {
                if let Bson::Document(gl) = value {
                    let c = ctx.ok_or_else(|| StorageError::new(1, "$graphLookup requires a collection context"))?;
                    docs = graph_lookup(c, docs, gl)?;
                }
            }
            "$replaceRoot" => {
                if let Bson::Document(d) = value {
                    if let Some(expr) = d.get("newRoot") {
                        docs = docs
                            .iter()
                            .filter_map(|d| match eval(expr, d) {
                                Bson::Document(nd) => Some(nd),
                                _ => None,
                            })
                            .collect();
                    }
                }
            }
            "$replaceWith" => {
                docs = docs
                    .iter()
                    .filter_map(|d| match eval(value, d) {
                        Bson::Document(nd) => Some(nd),
                        _ => None,
                    })
                    .collect();
            }
            "$sortByCount" => {
                let group = bson::doc! { "_id": value.clone(), "count": { "$sum": 1i32 } };
                docs = group_docs(docs, &group);
                docs.sort_by(|a, b| {
                    let ac = a.get("count");
                    let bc = b.get("count");
                    cmp_bson(bc, ac)
                });
            }
            "$sample" => {
                if let Bson::Document(d) = value {
                    let n = d.get("size").and_then(as_i64).unwrap_or(0).max(0) as usize;
                    shuffle_docs(&mut docs);
                    docs.truncate(n);
                }
            }
            "$facet" => {
                if let Bson::Document(facets) = value {
                    let mut out = Document::new();
                    for (fname, fval) in facets.iter() {
                        if let Bson::Array(stages) = fval {
                            let sub = run_stages(docs.clone(), ctx, stages)?;
                            out.insert(fname.clone(), Bson::Array(sub.into_iter().map(Bson::Document).collect()));
                        }
                    }
                    docs = vec![out];
                }
            }
            "$bucket" => {
                if let Bson::Document(spec) = value {
                    docs = bucket_stage(docs, spec)?;
                }
            }
            "$bucketAuto" => {
                if let Bson::Document(spec) = value {
                    docs = bucket_auto_stage(docs, spec)?;
                }
            }
            "$unionWith" => {
                let c = ctx.ok_or_else(|| StorageError::new(1, "$unionWith requires a collection context"))?;
                let (ucoll, upipeline, udb): (String, Vec<Bson>, String) = match value {
                    Bson::String(s) => (s.clone(), vec![], c.db.to_string()),
                    Bson::Document(d) => {
                        let coll = d
                            .get("coll")
                            .and_then(|v| v.as_str())
                            .or_else(|| d.get("collection").and_then(|v| v.as_str()))
                            .unwrap_or("")
                            .to_string();
                        let db = d.get("db").and_then(|v| v.as_str()).unwrap_or(c.db).to_string();
                        let pipeline = d.get("pipeline").and_then(|v| v.as_array()).cloned().unwrap_or_default();
                        (coll, pipeline, db)
                    }
                    _ => (String::new(), vec![], c.db.to_string()),
                };
                if !ucoll.is_empty() {
                    let udocs = c.storage.find(c.txn, &udb, &ucoll, &Document::new(), None, None, None, None)?;
                    let sub_ctx = Ctx { storage: c.storage, txn: c.txn, db: &udb, coll: &ucoll };
                    let mut udocs = run_stages(udocs, Some(&sub_ctx), &upipeline)?;
                    docs.append(&mut udocs);
                }
            }
            "$out" => {
                let c = ctx.ok_or_else(|| StorageError::new(1, "$out requires a collection context"))?;
                do_out(c, &docs, value)?;
                docs.clear();
                break;
            }
            "$merge" => {
                let c = ctx.ok_or_else(|| StorageError::new(1, "$merge requires a collection context"))?;
                do_merge(c, &docs, value)?;
                docs.clear();
                break;
            }
            _ => return Err(unknown_stage(name)),
        }
    }
    Ok(docs)
}

fn bucket_stage(docs: Vec<Document>, spec: &Document) -> Result<Vec<Document>, StorageError> {
    let group_by = spec.get("groupBy").cloned().unwrap_or(Bson::Null);
    let boundaries = match spec.get("boundaries") {
        Some(Bson::Array(arr)) if arr.len() >= 2 => arr.clone(),
        _ => return Err(StorageError::new(40065, "$bucket requires at least 2 boundaries")),
    };
    let default = spec.get("default").cloned();
    let output = spec.get("output").cloned();

    let mut buckets: Vec<Vec<Document>> = vec![Vec::new(); boundaries.len() - 1];
    let mut default_docs: Vec<Document> = Vec::new();
    for doc in docs {
        let val = eval(&group_by, &doc);
        let mut placed = false;
        for i in 0..boundaries.len() - 1 {
            let lo = cmp_bson(Some(&val), Some(&boundaries[i])) != Ordering::Less;
            let hi = cmp_bson(Some(&val), Some(&boundaries[i + 1])) == Ordering::Less;
            if lo && hi {
                buckets[i].push(doc.clone());
                placed = true;
                break;
            }
        }
        if !placed {
            if default.is_some() {
                default_docs.push(doc);
            } else {
                return Err(StorageError::new(
                    40066,
                    format!("$bucket could not find a matching branch for value {val:?}"),
                ));
            }
        }
    }

    let mut out = Vec::new();
    for (i, bucket_docs) in buckets.into_iter().enumerate() {
        if bucket_docs.is_empty() {
            continue;
        }
        let mut g = Document::new();
        g.insert("_id", boundaries[i].clone());
        if let Some(Bson::Document(o)) = &output {
            for (k, v) in o.iter() {
                g.insert(k.clone(), v.clone());
            }
        } else {
            g.insert("count", bson::doc! { "$sum": 1i32 });
        }
        let mut res = group_docs(bucket_docs, &g);
        if let Some(mut d) = res.pop() {
            d.insert("_id", boundaries[i].clone());
            out.push(d);
        }
    }
    if let Some(def) = default {
        if !default_docs.is_empty() {
            let mut g = Document::new();
            g.insert("_id", Bson::Null);
            if let Some(Bson::Document(o)) = &output {
                for (k, v) in o.iter() {
                    g.insert(k.clone(), v.clone());
                }
            } else {
                g.insert("count", bson::doc! { "$sum": 1i32 });
            }
            let mut res = group_docs(default_docs, &g);
            if let Some(mut d) = res.pop() {
                d.insert("_id", def);
                out.push(d);
            }
        }
    }
    Ok(out)
}

fn bucket_auto_stage(docs: Vec<Document>, spec: &Document) -> Result<Vec<Document>, StorageError> {
    let group_by = spec.get("groupBy").cloned().unwrap_or(Bson::Null);
    let nbuckets = spec.get("buckets").and_then(as_i64).unwrap_or(1).max(1) as usize;
    let output = spec.get("output").cloned();
    let mut keyed: Vec<(Bson, Document)> = docs
        .into_iter()
        .map(|d| {
            let key = eval(&group_by, &d);
            (key, d)
        })
        .collect();
    if keyed.is_empty() {
        return Ok(vec![]);
    }
    keyed.sort_by(|a, b| cmp_bson(Some(&a.0), Some(&b.0)));
    let per = (keyed.len() + nbuckets - 1) / nbuckets;
    let mut out = Vec::new();
    let mut i = 0;
    while i < keyed.len() {
        let end = (i + per).min(keyed.len());
        let chunk = &keyed[i..end];
        let min = chunk.first().map(|x| x.0.clone()).unwrap_or(Bson::Null);
        let max = chunk.last().map(|x| x.0.clone()).unwrap_or(Bson::Null);
        let mut g = Document::new();
        g.insert("_id", bson::doc! { "min": min, "max": max });
        if let Some(Bson::Document(o)) = &output {
            for (k, v) in o.iter() {
                g.insert(k.clone(), v.clone());
            }
        } else {
            g.insert("count", bson::doc! { "$sum": 1i32 });
        }
        let chunk_docs: Vec<Document> = chunk.iter().map(|(_, d)| d.clone()).collect();
        let mut res = group_docs(chunk_docs, &g);
        if let Some(d) = res.pop() {
            out.push(d);
        }
        i = end;
    }
    Ok(out)
}

fn strip_sentinel_vars(doc: &mut Document) {
    let keys: Vec<String> = doc.keys().filter(|k| k.starts_with('\u{1}')).cloned().collect();
    for k in keys {
        doc.remove(&k);
    }
}

fn do_out(ctx: &Ctx, docs: &[Document], value: &Bson) -> Result<(), StorageError> {
    let (tdb, tcoll): (String, String) = match value {
        Bson::String(s) => (ctx.db.to_string(), s.clone()),
        Bson::Document(d) => {
            let coll = d.get_str("coll").unwrap_or("").to_string();
            if coll.is_empty() {
                return Err(StorageError::new(40414, "$out requires a target collection"));
            }
            let db = d.get_str("db").unwrap_or(ctx.db).to_string();
            (db, coll)
        }
        _ => return Err(StorageError::new(40414, "$out requires a target collection")),
    };
    if tdb == ctx.db && tcoll == ctx.coll {
        // Replacing the source collection itself: dropping then re-inserting.
        let _ = ctx.storage.drop_collection(&tdb, &tcoll).map_err(|e| StorageError::new(1, e.to_string()))?;
    } else if ctx.storage.collection_exists(&tdb, &tcoll) {
        let _ = ctx.storage.drop_collection(&tdb, &tcoll).map_err(|e| StorageError::new(1, e.to_string()))?;
    }
    if !docs.is_empty() {
        let outcome = ctx.storage.insert(ctx.txn, &tdb, &tcoll, docs.to_vec(), false)?;
        if let Some((_, e)) = outcome.errors.into_iter().next() {
            return Err(e);
        }
    }
    Ok(())
}

fn do_merge(ctx: &Ctx, docs: &[Document], value: &Bson) -> Result<(), StorageError> {
    let (spec_db, spec_coll, into_default_db) = match value {
        Bson::String(s) => (ctx.db.to_string(), s.clone(), true),
        Bson::Document(d) => {
            let into = d.get("into");
            match into {
                Some(Bson::String(s)) => (ctx.db.to_string(), s.clone(), true),
                Some(Bson::Document(id)) => {
                    let coll = id.get_str("coll").unwrap_or("").to_string();
                    let db = id.get_str("db").unwrap_or(ctx.db).to_string();
                    (db, coll, false)
                }
                _ => (ctx.db.to_string(), String::new(), true),
            }
        }
        _ => (ctx.db.to_string(), String::new(), true),
    };
    let _ = into_default_db;
    let spec_doc = value.as_document().cloned().unwrap_or_default();
    if spec_coll.is_empty() {
        return Err(StorageError::new(40414, "$merge requires a target collection"));
    }
    let on_fields: Vec<String> = match spec_doc.get("on") {
        Some(Bson::String(s)) => vec![s.clone()],
        Some(Bson::Array(arr)) => arr.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect(),
        _ => vec!["_id".to_string()],
    };
    let when_matched = spec_doc
        .get("whenMatched")
        .and_then(|v| v.as_str().map(|s| s.to_string()))
        .unwrap_or_else(|| "merge".to_string());
    let when_not_matched = spec_doc
        .get("whenNotMatched")
        .and_then(|v| v.as_str().map(|s| s.to_string()))
        .unwrap_or_else(|| "insert".to_string());
    let matched_pipeline: Option<Vec<Bson>> = match spec_doc.get("whenMatched") {
        Some(Bson::Array(arr)) => Some(arr.clone()),
        _ => None,
    };

    for doc in docs {
        let mut filter = Document::new();
        let mut missing_on = false;
        for f in &on_fields {
            match get_path_value(doc, f) {
                Some(v) => {
                    filter.insert(f.clone(), v);
                }
                None => missing_on = true,
            }
        }
        if missing_on && !on_fields.is_empty() {
            if when_not_matched == "discard" {
                continue;
            }
            // Missing the 'on' fields: behaves like not matched, but can't be matched.
            let outcome = ctx.storage.insert(ctx.txn, &spec_db, &spec_coll, vec![doc.clone()], false)?;
            if let Some((_, e)) = outcome.errors.into_iter().next() {
                return Err(e);
            }
            continue;
        }
        let existing = ctx.storage.find(ctx.txn, &spec_db, &spec_coll, &filter, None, None, None, None)?;
        if existing.is_empty() {
            match when_not_matched.as_str() {
                "discard" => {}
                "fail" => {
                    return Err(StorageError::new(11000, "E11000 duplicate key error during $merge: no matching document"));
                }
                _ => {
                    let outcome = ctx.storage.insert(ctx.txn, &spec_db, &spec_coll, vec![doc.clone()], false)?;
                    if let Some((_, e)) = outcome.errors.into_iter().next() {
                        return Err(e);
                    }
                }
            }
        } else if let Some(pipe) = &matched_pipeline {
            for ex in existing {
                let mut wrapped = ex.clone();
                wrapped.insert("\u{1}new", Bson::Document(doc.clone()));
                let staged = run_stages(vec![wrapped], Some(ctx), pipe)?;
                if let Some(mut nd) = staged.into_iter().next() {
                    strip_sentinel_vars(&mut nd);
                    if nd.get("_id") != ex.get("_id") {
                        // preserve _id when not explicitly changed by pipeline output
                        if !nd.contains_key("_id") {
                            if let Some(id) = ex.get("_id") {
                                nd.insert("_id", id.clone());
                            }
                        }
                    }
                    if nd != ex {
                        let spec = UpdateSpec::from_bson(&Bson::Document(nd))?;
                        ctx.storage.update(ctx.txn, &spec_db, &spec_coll, &filter, &spec, false, false)?;
                    }
                }
            }
        } else {
            match when_matched.as_str() {
                "keepExisting" => {}
                "fail" => {
                    return Err(StorageError::new(11000, "E11000 duplicate key error during $merge"));
                }
                "replace" => {
                    let spec = UpdateSpec::from_bson(&Bson::Document(doc.clone()))?;
                    ctx.storage.update(ctx.txn, &spec_db, &spec_coll, &filter, &spec, false, false)?;
                }
                _ => {
                    let mut set_doc = Document::new();
                    for (k, v) in doc.iter() {
                        if k == "_id" {
                            continue;
                        }
                        set_doc.insert(k.clone(), v.clone());
                    }
                    let upd = Bson::Document(bson::doc! { "$set": Bson::Document(set_doc) });
                    let spec = UpdateSpec::from_bson(&upd)?;
                    ctx.storage.update(ctx.txn, &spec_db, &spec_coll, &filter, &spec, false, false)?;
                }
            }
        }
    }
    Ok(())
}

fn unwind(docs: Vec<Document>, value: &Bson) -> Vec<Document> {
    let (path, preserve, index_field) = match value {
        Bson::String(s) => (s.trim_start_matches('$').to_string(), false, None),
        Bson::Document(d) => {
            let Some(p) = d.get_str("path").ok() else {
                return docs;
            };
            (
                p.trim_start_matches('$').to_string(),
                d.get_bool("preserveNullAndEmptyArrays").unwrap_or(false),
                d.get_str("includeArrayIndex").ok().map(|s| s.to_string()),
            )
        }
        _ => return docs,
    };
    let mut out = Vec::new();
    for doc in docs {
        let val = get_path_value(&doc, &path);
        match val {
            Some(Bson::Array(arr)) => {
                if arr.is_empty() {
                    if preserve {
                        let mut nd = doc.clone();
                        if let Some(idx) = &index_field {
                            set_path(&mut nd, idx, Bson::Null);
                        }
                        out.push(nd);
                    }
                    continue;
                }
                for (i, item) in arr.into_iter().enumerate() {
                    let mut nd = doc.clone();
                    set_path(&mut nd, &path, item);
                    if let Some(idx) = &index_field {
                        set_path(&mut nd, idx, Bson::Int64(i as i64));
                    }
                    out.push(nd);
                }
            }
            Some(Bson::Null) | None => {
                if preserve {
                    let mut nd = doc.clone();
                    if let Some(idx) = &index_field {
                        set_path(&mut nd, idx, Bson::Null);
                    }
                    out.push(nd);
                }
            }
            Some(_) => {
                let mut nd = doc.clone();
                if let Some(idx) = &index_field {
                    set_path(&mut nd, idx, Bson::Int64(0));
                }
                out.push(nd);
            }
        }
    }
    out
}

fn is_numeric(v: &Bson) -> bool {
    matches!(v, Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_))
}

fn add_num(acc: &Bson, v: &Bson) -> Bson {
    match (acc, v) {
        (Bson::Int32(a), Bson::Int32(b)) => Bson::Int32(a.wrapping_add(*b)),
        (Bson::Int32(a), Bson::Int64(b)) => Bson::Int64(*a as i64 + *b),
        (Bson::Int64(a), Bson::Int32(b)) => Bson::Int64(a + *b as i64),
        (Bson::Int64(a), Bson::Int64(b)) => Bson::Int64(a + *b),
        _ => Bson::Double(as_f64(acc).unwrap_or(0.0) + as_f64(v).unwrap_or(0.0)),
    }
}

struct Group {
    key: Bson,
    acc: Document,
    avg_sum: BTreeMap<String, f64>,
    avg_cnt: BTreeMap<String, i64>,
    sd_sum: BTreeMap<String, f64>,
    sd_sumsq: BTreeMap<String, f64>,
    sd_cnt: BTreeMap<String, i64>,
    first_set: HashSet<String>,
}

fn group_docs(docs: Vec<Document>, group: &Document) -> Vec<Document> {
    let mut order: Vec<Group> = Vec::new();
    let mut index: BTreeMap<String, usize> = BTreeMap::new();

    // detect $avg and $stdDev* fields
    let mut avg_fields: Vec<String> = Vec::new();
    let mut sd_pop_fields: Vec<String> = Vec::new();
    let mut sd_samp_fields: Vec<String> = Vec::new();
    for (field, spec) in group.iter() {
        if field == "_id" {
            continue;
        }
        if let Bson::Document(sd) = spec {
            if sd.contains_key("$avg") {
                avg_fields.push(field.clone());
            }
            if sd.contains_key("$stdDevPop") {
                sd_pop_fields.push(field.clone());
            }
            if sd.contains_key("$stdDevSamp") {
                sd_samp_fields.push(field.clone());
            }
        }
    }

    for doc in &docs {
        let key = match group.get("_id") {
            Some(e) => {
                // _id is always an expression (field ref, document of expressions, or literal)
                match e {
                    Bson::String(s) if s.starts_with('$') => eval(e, doc),
                    Bson::Document(_) | Bson::Array(_) => eval(e, doc),
                    Bson::String(s) => Bson::String(s.clone()),
                    other => other.clone(),
                }
            }
            None => Bson::Null,
        };
        let key_string = format!("{key:?}");
        let idx = match index.get(&key_string) {
            Some(i) => *i,
            None => {
                let mut acc = Document::new();
                for (field, spec) in group.iter() {
                    if field == "_id" {
                        continue;
                    }
                    if let Bson::Document(sd) = spec {
                        if let Some((acc_op, _)) = sd.iter().next() {
                            match acc_op.as_str() {
                                "$sum" => {
                                    acc.insert(field.clone(), Bson::Int32(0));
                                }
                                "$count" => {
                                    acc.insert(field.clone(), Bson::Int32(0));
                                }
                                "$push" | "$addToSet" => {
                                    acc.insert(field.clone(), Bson::Array(vec![]));
                                }
                                "$mergeObjects" => {
                                    acc.insert(field.clone(), Bson::Document(Document::new()));
                                }
                                _ => {}
                            }
                        }
                    }
                }
                order.push(Group {
                    key: key.clone(),
                    acc,
                    avg_sum: BTreeMap::new(),
                    avg_cnt: BTreeMap::new(),
                    sd_sum: BTreeMap::new(),
                    sd_sumsq: BTreeMap::new(),
                    sd_cnt: BTreeMap::new(),
                    first_set: HashSet::new(),
                });
                index.insert(key_string, order.len() - 1);
                order.len() - 1
            }
        };
        let g = &mut order[idx];
        for (field, spec) in group.iter() {
            if field == "_id" {
                continue;
            }
            let Some(sd) = spec.as_document() else { continue };
            let Some((acc_op, acc_expr)) = sd.iter().next() else { continue };
            let val = if acc_op == "$count" {
                Bson::Int32(1)
            } else {
                eval(acc_expr, doc)
            };
            match acc_op.as_str() {
                "$sum" => {
                    if is_numeric(&val) {
                        let cur = g.acc.get(field).cloned().unwrap_or(Bson::Int32(0));
                        g.acc.insert(field.clone(), add_num(&cur, &val));
                    }
                }
                "$count" => {
                    let cur = g.acc.get(field).and_then(as_i64).unwrap_or(0);
                    g.acc.insert(field.clone(), Bson::Int32((cur + 1) as i32));
                }
                "$avg" => {
                    if is_numeric(&val) {
                        *g.avg_sum.entry(field.clone()).or_insert(0.0) += as_f64(&val).unwrap_or(0.0);
                        *g.avg_cnt.entry(field.clone()).or_insert(0) += 1;
                    }
                }
                "$stdDevPop" | "$stdDevSamp" => {
                    if is_numeric(&val) {
                        let x = as_f64(&val).unwrap_or(0.0);
                        *g.sd_sum.entry(field.clone()).or_insert(0.0) += x;
                        *g.sd_sumsq.entry(field.clone()).or_insert(0.0) += x * x;
                        *g.sd_cnt.entry(field.clone()).or_insert(0) += 1;
                    }
                }
                "$min" | "$max" => {
                    if val == Bson::Null || val == Bson::Undefined {
                        continue;
                    }
                    match g.acc.get(field) {
                        None => {
                            g.acc.insert(field.clone(), val);
                        }
                        Some(cur) => {
                            let ord = cmp_bson(Some(&val), Some(cur));
                            let replace = if acc_op == "$min" {
                                ord == Ordering::Less
                            } else {
                                ord == Ordering::Greater
                            };
                            if replace {
                                g.acc.insert(field.clone(), val);
                            }
                        }
                    }
                }
                "$first" => {
                    if !g.first_set.contains(field) {
                        g.acc.insert(field.clone(), val);
                        g.first_set.insert(field.clone());
                    }
                }
                "$last" => {
                    g.acc.insert(field.clone(), val);
                }
                "$push" => {
                    if let Some(Bson::Array(arr)) = g.acc.get_mut(field) {
                        arr.push(val);
                    }
                }
                "$addToSet" => {
                    if let Some(Bson::Array(arr)) = g.acc.get_mut(field) {
                        if !arr.contains(&val) {
                            arr.push(val);
                        }
                    }
                }
                "$mergeObjects" => {
                    if let Some(Bson::Document(cur)) = g.acc.get_mut(field) {
                        if let Bson::Document(nd) = val {
                            for (k, v) in nd.iter() {
                                cur.insert(k.clone(), v.clone());
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    order
        .into_iter()
        .map(|g| {
            let mut out = Document::new();
            out.insert("_id", g.key);
            for (k, v) in g.acc.iter() {
                out.insert(k.clone(), v.clone());
            }
            for f in &avg_fields {
                let sum = g.avg_sum.get(f).copied().unwrap_or(0.0);
                let cnt = g.avg_cnt.get(f).copied().unwrap_or(0);
                if cnt == 0 {
                    out.insert(f.clone(), Bson::Null);
                } else {
                    out.insert(f.clone(), Bson::Double(sum / cnt as f64));
                }
            }
            for f in &sd_pop_fields {
                let n = g.sd_cnt.get(f).copied().unwrap_or(0);
                if n == 0 {
                    out.insert(f.clone(), Bson::Null);
                } else {
                    let sum = g.sd_sum.get(f).copied().unwrap_or(0.0);
                    let sumsq = g.sd_sumsq.get(f).copied().unwrap_or(0.0);
                    let mean = sum / n as f64;
                    let var = (sumsq / n as f64 - mean * mean).max(0.0);
                    out.insert(f.clone(), Bson::Double(var.sqrt()));
                }
            }
            for f in &sd_samp_fields {
                let n = g.sd_cnt.get(f).copied().unwrap_or(0);
                if n <= 1 {
                    out.insert(f.clone(), Bson::Null);
                } else {
                    let sum = g.sd_sum.get(f).copied().unwrap_or(0.0);
                    let sumsq = g.sd_sumsq.get(f).copied().unwrap_or(0.0);
                    let mean = sum / n as f64;
                    let var = ((sumsq - n as f64 * mean * mean) / (n as f64 - 1.0)).max(0.0);
                    out.insert(f.clone(), Bson::Double(var.sqrt()));
                }
            }
            out
        })
        .collect()
}

fn lookup_docs(ctx: &Ctx, docs: Vec<Document>, lookup: &Document) -> Result<Vec<Document>, StorageError> {
    let from = lookup.get_str("from").unwrap_or("").to_string();
    let as_field = lookup.get_str("as").unwrap_or("matched").to_string();
    let local_field = lookup.get_str("localField").ok().map(|s| s.to_string());
    let foreign_field = lookup.get_str("foreignField").ok().map(|s| s.to_string());
    let pipeline = lookup.get_array("pipeline").ok().cloned();
    let let_vars = lookup.get_document("let").ok().cloned();
    let mut out = Vec::with_capacity(docs.len());

    let foreign_ctx = Ctx { storage: ctx.storage, txn: ctx.txn, db: ctx.db, coll: &from };

    // If the pipeline does not depend on any per-document variables and there is no
    // localField/foreignField pairing, compute it once.
    if pipeline.is_some() && let_vars.is_none() && (local_field.is_none() || foreign_field.is_none()) {
        let all = ctx.storage.find(ctx.txn, ctx.db, &from, &Document::new(), None, None, None, None)?;
        let matches = run_stages(all, Some(&foreign_ctx), pipeline.as_ref().unwrap())?;
        for mut doc in docs {
            set_path(&mut doc, &as_field, Bson::Array(matches.iter().cloned().map(Bson::Document).collect()));
            out.push(doc);
        }
        return Ok(out);
    }

    for doc in docs {
        let mut base: Vec<Document> = if let (Some(lf), Some(ff)) = (&local_field, &foreign_field) {
            let lv = get_path_value(&doc, lf).unwrap_or(Bson::Null);
            let filter = match &lv {
                Bson::Array(arr) => bson::doc! { ff.clone(): { "$in": Bson::Array(arr.clone()) } },
                other => bson::doc! { ff.clone(): other.clone() },
            };
            ctx.storage.find(ctx.txn, ctx.db, &from, &filter, None, None, None, None)?
        } else {
            ctx.storage.find(ctx.txn, ctx.db, &from, &Document::new(), None, None, None, None)?
        };
        if let Some(vars) = &let_vars {
            let evaluated: Vec<(String, Bson)> = vars.iter().map(|(name, expr)| (name.clone(), eval(expr, &doc))).collect();
            for fd in base.iter_mut() {
                for (name, val) in &evaluated {
                    fd.insert(format!("\u{1}{}", name), val.clone());
                }
            }
        }
        let mut matches = match &pipeline {
            Some(p) => run_stages(base, Some(&foreign_ctx), p)?,
            None => base,
        };
        if let_vars.is_some() {
            for m in matches.iter_mut() {
                strip_sentinel_vars(m);
            }
        }
        let mut doc = doc;
        set_path(&mut doc, &as_field, Bson::Array(matches.drain(..).map(Bson::Document).collect()));
        out.push(doc);
    }
    Ok(out)
}

fn bson_key(v: &Bson) -> String {
    format!("{v:?}")
}

fn graph_lookup(ctx: &Ctx, docs: Vec<Document>, gl: &Document) -> Result<Vec<Document>, StorageError> {
    let from = gl.get_str("from").unwrap_or("").to_string();
    let as_field = gl.get_str("as").unwrap_or("matched").to_string();
    let connect_from = gl.get_str("connectFromField").unwrap_or("").to_string();
    let connect_to = gl.get_str("connectToField").unwrap_or("").to_string();
    let max_depth = gl.get("maxDepth").and_then(as_i64);
    let depth_field = gl.get_str("depthField").ok().map(|s| s.to_string());
    let restrict = gl.get_document("restrictSearchWithMatch").ok().cloned();
    let start_with = gl.get("startWith").cloned().unwrap_or(Bson::Null);
    let mut out = Vec::with_capacity(docs.len());
    for mut doc in docs {
        let start = eval(&start_with, &doc);
        let mut frontier: Vec<(Bson, i64)> = match start {
            Bson::Array(arr) => arr.into_iter().map(|v| (v, 0)).collect(),
            Bson::Null | Bson::Undefined => vec![],
            other => vec![(other, 0)],
        };
        let mut visited: HashSet<String> = HashSet::new();
        let mut found: Vec<Document> = Vec::new();
        let mut guard = 0usize;
        while !frontier.is_empty() && guard < 100_000 {
            guard += 1;
            let (value, depth) = frontier.remove(0);
            let mut filter = bson::doc! { connect_to.clone(): value.clone() };
            if let Some(r) = &restrict {
                for (k, v) in r.iter() {
                    filter.insert(k.clone(), v.clone());
                }
            }
            let matches = ctx.storage.find(ctx.txn, ctx.db, &from, &filter, None, None, None, None)?;
            for m in matches {
                let id = bson_key(m.get("_id").unwrap_or(&Bson::Null));
                if !visited.insert(id) {
                    continue;
                }
                let mut copy = m.clone();
                if let Some(df) = &depth_field {
                    copy.insert(df.clone(), Bson::Int64(depth));
                }
                found.push(copy);
                if let Some(md) = max_depth {
                    if depth >= md {
                        continue;
                    }
                }
                if let Some(cv) = get_path_value(&m, &connect_from) {
                    match cv {
                        Bson::Array(arr) => {
                            for v in arr {
                                frontier.push((v, depth + 1));
                            }
                        }
                        Bson::Null => {}
                        other => frontier.push((other, depth + 1)),
                    }
                }
            }
        }
        set_path(&mut doc, &as_field, Bson::Array(found.into_iter().map(Bson::Document).collect()));
        out.push(doc);
    }
    Ok(out)
}
