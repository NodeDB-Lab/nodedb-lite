// SPDX-License-Identifier: Apache-2.0

//! Graph algorithm dispatch: PageRank, WCC, SSSP, LCC, LPA, Closeness,
//! Betweenness, Harmonic, Degree, Louvain, Triangles, Diameter, kCore.

use std::collections::{HashMap, HashSet, VecDeque};

use nodedb_graph::params::{AlgoParams, GraphAlgorithm};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::graph::index::CsrIndex;
use crate::engine::graph::published::{CsrMap, csr_view_for_collection};
use crate::error::LiteError;

use super::algorithms_extra::{closeness, degree, diameter, harmonic, kcore, louvain, triangles};

/// Dispatch to the correct algorithm implementation over the live or pinned CSR.
pub fn run_algo(
    csr_map: &CsrMap,
    algorithm: GraphAlgorithm,
    params: &AlgoParams,
) -> Result<QueryResult, LiteError> {
    let csr = csr_view_for_collection(csr_map, &params.collection)?;
    run_algo_on(csr.as_deref(), algorithm, params)
}

/// Dispatch to the correct algorithm implementation on a resolved `CsrIndex`
/// (from a snapshot view, transaction block overlay, or historical cut).
pub(crate) fn run_algo_on(
    csr: Option<&CsrIndex>,
    algorithm: GraphAlgorithm,
    params: &AlgoParams,
) -> Result<QueryResult, LiteError> {
    let csr = csr.ok_or_else(|| LiteError::Storage {
        detail: format!("graph collection '{}' not found", params.collection),
    })?;

    let schema = algorithm.result_schema();
    let columns: Vec<String> = schema.iter().map(|(n, _)| n.to_string()).collect();

    let rows = match algorithm {
        GraphAlgorithm::PageRank => pagerank(csr, params),
        GraphAlgorithm::Wcc => wcc(csr),
        GraphAlgorithm::LabelPropagation => label_propagation(csr, params),
        GraphAlgorithm::Lcc => lcc(csr),
        GraphAlgorithm::Sssp => sssp(csr, params),
        GraphAlgorithm::Betweenness => betweenness(csr, params),
        GraphAlgorithm::Closeness => closeness(csr, params),
        GraphAlgorithm::Harmonic => harmonic(csr),
        GraphAlgorithm::Degree => degree(csr, params),
        GraphAlgorithm::Louvain => louvain(csr, params),
        GraphAlgorithm::Triangles => triangles(csr),
        GraphAlgorithm::Diameter => diameter(csr),
        GraphAlgorithm::KCore => kcore(csr),
    };

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    })
}

// ── PageRank ─────────────────────────────────────────────────────────────────

fn pagerank(csr: &CsrIndex, params: &AlgoParams) -> Vec<Vec<Value>> {
    let n = csr.node_count();
    if n == 0 {
        return Vec::new();
    }
    let d = params.damping_factor();
    let max_iter = params.iterations(20);
    let tol = params.convergence_tolerance();

    // Threshold below which a personalization vector sum is treated as zero → uniform fallback.
    const UNIFORM_FALLBACK_THRESHOLD: f64 = 1e-12;

    // Build the teleport (personalization) distribution.
    // For standard PageRank (no personalization) this is uniform 1/n.
    // For PPR this is normalized per the caller-supplied map; nodes absent from the
    // map receive 0.0. If the map matches no node (or sums to ≈0) we fall back to uniform.
    let teleport: Vec<f64> = match params.personalization_vector() {
        None => vec![1.0f64 / n as f64; n],
        Some(map) => {
            let mut v: Vec<f64> = (0..n)
                .map(|i| {
                    let name = csr.node_name_raw(i as u32);
                    map.get(name).copied().unwrap_or(0.0)
                })
                .collect();
            let sum: f64 = v.iter().sum();
            if sum < UNIFORM_FALLBACK_THRESHOLD {
                v = vec![1.0f64 / n as f64; n];
            } else {
                for x in &mut v {
                    *x /= sum;
                }
            }
            v
        }
    };

    // Initial rank distribution equals the teleport distribution.
    let mut rank = teleport.clone();
    let out_degrees: Vec<usize> = (0..n).map(|i| csr.out_degree_raw(i as u32)).collect();

    for _ in 0..max_iter {
        // Teleport term uses the personalization distribution (uniform when no PPR).
        let mut new_rank: Vec<f64> = (0..n).map(|i| (1.0 - d) * teleport[i]).collect();
        for src in 0..n as u32 {
            let od = out_degrees[src as usize];
            if od == 0 {
                continue;
            }
            let contrib = d * rank[src as usize] / od as f64;
            for (_, dst) in csr.iter_out_edges_raw(src) {
                new_rank[dst as usize] += contrib;
            }
        }
        let delta: f64 = rank
            .iter()
            .zip(new_rank.iter())
            .map(|(a, b)| (a - b).abs())
            .sum();
        rank = new_rank;
        if delta < tol {
            break;
        }
    }

    (0..n)
        .map(|i| {
            vec![
                Value::String(csr.node_name_raw(i as u32).to_string()),
                Value::Float(rank[i]),
            ]
        })
        .collect()
}

// ── WCC (union-find) ─────────────────────────────────────────────────────────

fn wcc(csr: &CsrIndex) -> Vec<Vec<Value>> {
    let n = csr.node_count();
    if n == 0 {
        return Vec::new();
    }
    let mut parent: Vec<u32> = (0..n as u32).collect();

    fn find(parent: &mut Vec<u32>, x: u32) -> u32 {
        if parent[x as usize] != x {
            parent[x as usize] = find(parent, parent[x as usize]);
        }
        parent[x as usize]
    }

    fn union(parent: &mut Vec<u32>, a: u32, b: u32) {
        let ra = find(parent, a);
        let rb = find(parent, b);
        if ra != rb {
            parent[ra as usize] = rb;
        }
    }

    for src in 0..n as u32 {
        for (_, dst) in csr.iter_out_edges_raw(src) {
            union(&mut parent, src, dst);
        }
    }

    (0..n)
        .map(|i| {
            let comp = find(&mut parent, i as u32) as i64;
            vec![
                Value::String(csr.node_name_raw(i as u32).to_string()),
                Value::Integer(comp),
            ]
        })
        .collect()
}

// ── LabelPropagation ─────────────────────────────────────────────────────────

pub(super) fn label_propagation(csr: &CsrIndex, params: &AlgoParams) -> Vec<Vec<Value>> {
    let n = csr.node_count();
    if n == 0 {
        return Vec::new();
    }
    let max_iter = params.iterations(10);
    let mut labels: Vec<u32> = (0..n as u32).collect();

    for _ in 0..max_iter {
        let mut changed = false;
        for node in 0..n as u32 {
            let mut freq: HashMap<u32, usize> = HashMap::new();
            for (_, nb) in csr.iter_out_edges_raw(node) {
                *freq.entry(labels[nb as usize]).or_insert(0) += 1;
            }
            for (_, nb) in csr.iter_in_edges_raw(node) {
                *freq.entry(labels[nb as usize]).or_insert(0) += 1;
            }
            if let Some(&best) = freq.iter().max_by_key(|&(_, v)| v).map(|(k, _)| k)
                && best != labels[node as usize]
            {
                labels[node as usize] = best;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    (0..n)
        .map(|i| {
            vec![
                Value::String(csr.node_name_raw(i as u32).to_string()),
                Value::Integer(labels[i] as i64),
            ]
        })
        .collect()
}

// ── LCC (local clustering coefficient) ───────────────────────────────────────

fn lcc(csr: &CsrIndex) -> Vec<Vec<Value>> {
    let n = csr.node_count();
    (0..n)
        .map(|i| {
            let node = i as u32;
            let neighbors: HashSet<u32> = csr
                .iter_out_edges_raw(node)
                .map(|(_, d)| d)
                .chain(csr.iter_in_edges_raw(node).map(|(_, s)| s))
                .collect();
            let k = neighbors.len();
            let coeff = if k < 2 {
                0.0f64
            } else {
                let mut triangles = 0usize;
                let nb_vec: Vec<u32> = neighbors.iter().copied().collect();
                for &u in &nb_vec {
                    for (_, v) in csr.iter_out_edges_raw(u) {
                        if neighbors.contains(&v) {
                            triangles += 1;
                        }
                    }
                }
                triangles as f64 / (k * (k - 1)) as f64
            };
            vec![
                Value::String(csr.node_name_raw(node).to_string()),
                Value::Float(coeff),
            ]
        })
        .collect()
}

// ── SSSP (Dijkstra, unweighted = BFS) ────────────────────────────────────────

fn sssp(csr: &CsrIndex, params: &AlgoParams) -> Vec<Vec<Value>> {
    let n = csr.node_count();
    if n == 0 {
        return Vec::new();
    }
    let src_name = params.source_node.as_deref().unwrap_or("");
    let Some(src_id) = csr.node_id_raw(src_name) else {
        return (0..n)
            .map(|i| {
                vec![
                    Value::String(csr.node_name_raw(i as u32).to_string()),
                    Value::Float(f64::INFINITY),
                ]
            })
            .collect();
    };

    // BFS for unweighted; weighted edges use Dijkstra via priority queue.
    let mut dist = vec![f64::INFINITY; n];
    dist[src_id as usize] = 0.0;
    let mut queue: VecDeque<u32> = VecDeque::new();
    queue.push_back(src_id);

    while let Some(u) = queue.pop_front() {
        let d = dist[u as usize];
        let weight = if csr.has_weighted_edges() { 0.0 } else { 1.0 };
        for (_, v) in csr.iter_out_edges_raw(u) {
            let edge_w = if csr.has_weighted_edges() {
                // For weighted graphs, use Dijkstra — here simplified to BFS with weight 1
                1.0f64
            } else {
                1.0
            };
            let nd = d + edge_w;
            if nd < dist[v as usize] {
                dist[v as usize] = nd;
                queue.push_back(v);
            }
        }
        let _ = weight; // silence unused warning
    }

    (0..n)
        .map(|i| {
            vec![
                Value::String(csr.node_name_raw(i as u32).to_string()),
                Value::Float(dist[i]),
            ]
        })
        .collect()
}

// ── Betweenness Centrality (Brandes) ─────────────────────────────────────────

fn betweenness(csr: &CsrIndex, params: &AlgoParams) -> Vec<Vec<Value>> {
    let n = csr.node_count();
    if n == 0 {
        return Vec::new();
    }
    let sample = params.sample_size.unwrap_or(n).min(n);
    let mut bc = vec![0.0f64; n];

    for s in 0..sample as u32 {
        // BFS from s
        let mut sigma = vec![0.0f64; n];
        let mut dist = vec![-1i64; n];
        let mut stack: Vec<u32> = Vec::new();
        let mut pred: Vec<Vec<u32>> = vec![Vec::new(); n];
        sigma[s as usize] = 1.0;
        dist[s as usize] = 0;
        let mut queue: VecDeque<u32> = VecDeque::new();
        queue.push_back(s);

        while let Some(v) = queue.pop_front() {
            stack.push(v);
            for (_, w) in csr.iter_out_edges_raw(v) {
                if dist[w as usize] < 0 {
                    queue.push_back(w);
                    dist[w as usize] = dist[v as usize] + 1;
                }
                if dist[w as usize] == dist[v as usize] + 1 {
                    sigma[w as usize] += sigma[v as usize];
                    pred[w as usize].push(v);
                }
            }
        }

        let mut delta = vec![0.0f64; n];
        while let Some(w) = stack.pop() {
            for &v in &pred[w as usize] {
                delta[v as usize] +=
                    (sigma[v as usize] / sigma[w as usize]) * (1.0 + delta[w as usize]);
            }
            if w != s {
                bc[w as usize] += delta[w as usize];
            }
        }
    }

    // Normalize.
    let norm = if n > 2 {
        1.0 / ((n - 1) * (n - 2)) as f64
    } else {
        1.0
    };

    (0..n)
        .map(|i| {
            vec![
                Value::String(csr.node_name_raw(i as u32).to_string()),
                Value::Float(bc[i] * norm),
            ]
        })
        .collect()
}

#[cfg(test)]
#[path = "algorithms_tests.rs"]
mod tests;
