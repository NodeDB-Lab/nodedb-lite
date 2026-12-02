// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use super::*;

fn make_triangle_csr() -> CsrIndex {
    let mut csr = CsrIndex::new(crate::query::graph_ops::test_memory());
    csr.add_edge("a", "E", "b").unwrap();
    csr.add_edge("b", "E", "c").unwrap();
    csr.add_edge("c", "E", "a").unwrap();
    csr
}

fn make_csr_map(csr: CsrIndex) -> CsrMap {
    let mut map = HashMap::new();
    map.insert("g".to_string(), Arc::new(csr));
    Arc::new(Mutex::new(map))
}

fn default_params(collection: &str) -> AlgoParams {
    AlgoParams {
        collection: collection.to_string(),
        ..Default::default()
    }
}

#[test]
fn test_pagerank_sums_to_one() {
    let csr = make_triangle_csr();
    let m = make_csr_map(csr);
    let p = default_params("g");
    let result = run_algo(&m, GraphAlgorithm::PageRank, &p).unwrap();
    let total: f64 = result
        .rows
        .iter()
        .filter_map(|r| {
            if let Value::Float(f) = r[1] {
                Some(f)
            } else {
                None
            }
        })
        .sum();
    assert!((total - 1.0).abs() < 0.01, "total={total}");
}

#[test]
fn test_wcc_one_component() {
    let csr = make_triangle_csr();
    let m = make_csr_map(csr);
    let p = default_params("g");
    let result = run_algo(&m, GraphAlgorithm::Wcc, &p).unwrap();
    let comps: HashSet<i64> = result
        .rows
        .iter()
        .filter_map(|r| {
            if let Value::Integer(c) = r[1] {
                Some(c)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(comps.len(), 1);
}

#[test]
fn test_degree_centrality() {
    let csr = make_triangle_csr();
    let m = make_csr_map(csr);
    let p = default_params("g");
    let result = run_algo(&m, GraphAlgorithm::Degree, &p).unwrap();
    assert_eq!(result.rows.len(), 3);
}

#[test]
fn test_kcore_triangle() {
    let csr = make_triangle_csr();
    let m = make_csr_map(csr);
    let p = default_params("g");
    let result = run_algo(&m, GraphAlgorithm::KCore, &p).unwrap();
    for row in &result.rows {
        if let Value::Integer(k) = row[1] {
            assert!(k >= 1, "coreness should be >= 1");
        }
    }
}

#[test]
fn test_pagerank_personalized_concentrates_on_seed() {
    let csr = make_triangle_csr();
    let m = make_csr_map(csr);
    let mut pv = HashMap::new();
    pv.insert("a".to_string(), 1.0f64);
    let p = AlgoParams {
        collection: "g".to_string(),
        personalization_vector: Some(pv),
        ..Default::default()
    };
    let result = run_algo(&m, GraphAlgorithm::PageRank, &p).unwrap();

    let ranks: HashMap<String, f64> = result
        .rows
        .iter()
        .filter_map(|r| match (&r[0], &r[1]) {
            (Value::String(s), Value::Float(f)) => Some((s.clone(), *f)),
            _ => None,
        })
        .collect();

    let rank_a = ranks["a"];
    let rank_b = ranks["b"];
    let rank_c = ranks["c"];

    assert!(
        rank_a > rank_b && rank_a > rank_c,
        "seeded node 'a' should have highest rank; got a={rank_a}, b={rank_b}, c={rank_c}"
    );

    let total: f64 = ranks.values().sum();
    assert!(
        (total - 1.0).abs() < 0.01,
        "PPR ranks should sum to 1.0; got {total}"
    );
}

#[test]
fn test_pagerank_personalized_falls_back_to_uniform_when_zero() {
    let csr = make_triangle_csr();
    let csr2 = make_triangle_csr();
    let m_uniform = make_csr_map(csr);
    let m_ppr = make_csr_map(csr2);

    let p_uniform = default_params("g");

    let mut pv = HashMap::new();
    pv.insert("nonexistent_node".to_string(), 1.0f64);
    let p_ppr = AlgoParams {
        collection: "g".to_string(),
        personalization_vector: Some(pv),
        ..Default::default()
    };

    let r_uniform = run_algo(&m_uniform, GraphAlgorithm::PageRank, &p_uniform).unwrap();
    let r_ppr = run_algo(&m_ppr, GraphAlgorithm::PageRank, &p_ppr).unwrap();

    for (ru, rp) in r_uniform.rows.iter().zip(r_ppr.rows.iter()) {
        if let (Value::Float(fu), Value::Float(fp)) = (&ru[1], &rp[1]) {
            assert!(
                (fu - fp).abs() < 1e-10,
                "fallback PPR rank {fp} should equal uniform rank {fu}"
            );
        }
    }
}

#[test]
fn test_pagerank_unchanged_without_personalization() {
    let csr = make_triangle_csr();
    let csr2 = make_triangle_csr();
    let m1 = make_csr_map(csr);
    let m2 = make_csr_map(csr2);

    let p = default_params("g");
    let r1 = run_algo(&m1, GraphAlgorithm::PageRank, &p).unwrap();
    let r2 = run_algo(&m2, GraphAlgorithm::PageRank, &p).unwrap();

    let total: f64 = r1
        .rows
        .iter()
        .filter_map(|r| {
            if let Value::Float(f) = r[1] {
                Some(f)
            } else {
                None
            }
        })
        .sum();
    assert!((total - 1.0).abs() < 0.01, "total={total}");

    for (a, b) in r1.rows.iter().zip(r2.rows.iter()) {
        if let (Value::Float(fa), Value::Float(fb)) = (&a[1], &b[1]) {
            assert!(
                (fa - fb).abs() < 1e-15,
                "ranks must be deterministic: {fa} vs {fb}"
            );
        }
    }
}
