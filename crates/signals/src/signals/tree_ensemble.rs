//! `TreeEnsemble` signal.
//!
//! Evaluates a gradient-boosted decision tree ensemble (such as an exported
//! XGBoost `gbtree`/`dart` model) over ordered child Signals.
//!
//! Parameters:
//! - `signals`: ordered signal ids matching the model's feature indices `0..N-1`.
//! - `trees`: array of tree objects, each with parallel arrays of length `>= 1`:
//!   - `split_indices`: integer feature index for each node (ignored for leaves).
//!   - `split_conditions`: split threshold for internal nodes or leaf weight for
//!     leaf nodes (`f32` precision, matching XGBoost).
//!   - `left_children`: left child node index, or `-1` for a leaf node.
//!   - `right_children`: right child node index, or `-1` for a leaf node.
//!   - `default_left`: boolean (or `0`/`1`) indicating whether missing values
//!     route to `left_children` at internal nodes.
//! - `base_margin`: optional finite numeric offset added in margin space before
//!   the link function (default `0.0`).
//! - `link`: optional output link function: `"identity"` (default),
//!   `"logistic"`, or `"exp"`.
//! - `allow_missing`: optional boolean (default `false`). When `false`, any
//!   invalid or non-finite input signal makes the ensemble invalid. When
//!   `true`, an invalid or non-finite input signal is treated as missing and
//!   routed along `default_left`.
//!
//! Behavior:
//! - Recomputes whenever any dependency's value or validity changes, including
//!   during after-packet cleanup when a dependency changes in that phase.
//! - Compares each input `f64` cast to `f32` with strict `<` against the node's
//!   `f32` split threshold, matching XGBoost's split evaluation.
//! - Emits `link(base_margin + sum(tree_leaf_values))` when finite.

use monte_config::SignalConfig;
use monte_core::SignalId;
use serde_json::Value;

use super::{PropagationGate, clock_active};
use crate::{
    BuildError, Dependency, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    optional_bool_param, optional_f64_param, required_id, required_signal_id_array_param,
};

const LEAF_CHILD: u32 = u32::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LinkFunction {
    Identity,
    Logistic,
    Exp,
}

impl LinkFunction {
    fn parse(signal: &Option<SignalId>, raw: &str) -> Result<Self, BuildError> {
        match raw {
            "identity" => Ok(Self::Identity),
            "logistic" => Ok(Self::Logistic),
            "exp" => Ok(Self::Exp),
            other => Err(BuildError::InvalidField {
                signal: signal.clone(),
                field: "link".to_owned(),
                message: format!(
                    "unsupported link function '{other}'; expected 'identity', 'logistic', or 'exp'"
                ),
            }),
        }
    }

    fn apply(self, margin: f64) -> f64 {
        match self {
            Self::Identity => margin,
            Self::Logistic => {
                if margin >= 0.0 {
                    1.0 / (1.0 + libm::exp(-margin))
                } else {
                    let e = libm::exp(margin);
                    e / (1.0 + e)
                }
            }
            Self::Exp => libm::exp(margin),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct TreeNode {
    feature_idx: u32,
    left: u32,
    right: u32,
    default_left: bool,
    /// Split threshold for internal nodes, or leaf weight for leaf nodes.
    value: f32,
}

impl TreeNode {
    #[inline]
    fn is_leaf(self) -> bool {
        self.left == LEAF_CHILD
    }
}

#[derive(Clone, Debug)]
struct TreeEnsembleSignal {
    id: SignalId,
    inputs: Vec<Dependency>,
    clock: Option<Dependency>,
    dependencies: Vec<SignalId>,
    nodes: Vec<TreeNode>,
    tree_roots: Vec<usize>,
    base_margin: f64,
    link: LinkFunction,
    allow_missing: bool,
    feature_buf: Vec<Option<f32>>,
    propagation: PropagationGate,
    value: SignalValue,
    is_valid: bool,
}

impl Signal for TreeEnsembleSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn gating_clock(&self) -> Option<&SignalId> {
        self.clock.as_ref().map(Dependency::id)
    }

    fn resolve_dependencies(&mut self, ctx: &SignalContext) {
        for input in &mut self.inputs {
            input.resolve(ctx);
        }
        if let Some(clock) = &mut self.clock {
            clock.resolve(ctx);
        }
    }

    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute_once_per_propagation(ctx)
    }

    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.recompute_once_per_propagation(ctx)
    }

    fn on_after_packet_signal_changed(&mut self, ctx: &SignalContext) -> SignalUpdate {
        // After-packet cleanup does not advance `propagation_id`, so recompute
        // directly without the propagation guard.
        self.recompute(ctx)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl TreeEnsembleSignal {
    fn recompute_once_per_propagation(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if !self.propagation.enter(ctx) {
            return SignalUpdate::none();
        }
        self.recompute(ctx)
    }

    fn evaluate_features(&self, features: &[Option<f32>]) -> Option<f64> {
        let mut margin = self.base_margin;
        for &root in &self.tree_roots {
            let mut idx = root;
            loop {
                let node = self.nodes[idx];
                if node.is_leaf() {
                    margin += f64::from(node.value);
                    break;
                }
                let go_left = match features[node.feature_idx as usize] {
                    Some(x) => x < node.value,
                    None => node.default_left,
                };
                idx = if go_left { node.left } else { node.right } as usize;
            }
        }
        if !margin.is_finite() {
            return None;
        }
        let output = self.link.apply(margin);
        output.is_finite().then_some(output)
    }

    fn recompute(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if let Some(clock) = &self.clock {
            if !clock_active(ctx, clock) {
                return SignalUpdate::none();
            }
        }
        for (slot, input) in self.feature_buf.iter_mut().zip(&self.inputs) {
            match ctx.valid_finite_number(input) {
                Some(value) => *slot = Some(value as f32),
                None if self.allow_missing => *slot = None,
                None => return self.set_number_and_validity(None),
            }
        }
        let next = self.evaluate_features(&self.feature_buf);
        self.set_number_and_validity(next)
    }
}

impl MutableSignalState for TreeEnsembleSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

fn invalid_field(config: &SignalConfig, field: &str, message: impl Into<String>) -> BuildError {
    BuildError::InvalidField {
        signal: config.id.clone(),
        field: field.to_owned(),
        message: message.into(),
    }
}

fn parse_i64_array(
    config: &SignalConfig,
    obj: &serde_json::Map<String, Value>,
    tree_idx: usize,
    key: &str,
) -> Result<Vec<i64>, BuildError> {
    let field = format!("trees[{tree_idx}].{key}");
    let Some(value) = obj.get(key) else {
        return Err(BuildError::MissingField {
            signal: config.id.clone(),
            field,
        });
    };
    let Some(items) = value.as_array() else {
        return Err(invalid_field(
            config,
            &field,
            "expected an array of integers",
        ));
    };
    items
        .iter()
        .map(|item| {
            item.as_i64()
                .ok_or_else(|| invalid_field(config, &field, "expected integer elements"))
        })
        .collect()
}

fn parse_f32_array(
    config: &SignalConfig,
    obj: &serde_json::Map<String, Value>,
    tree_idx: usize,
    key: &str,
) -> Result<Vec<f32>, BuildError> {
    let field = format!("trees[{tree_idx}].{key}");
    let Some(value) = obj.get(key) else {
        return Err(BuildError::MissingField {
            signal: config.id.clone(),
            field,
        });
    };
    let Some(items) = value.as_array() else {
        return Err(invalid_field(
            config,
            &field,
            "expected an array of numbers",
        ));
    };
    items
        .iter()
        .map(|item| {
            let num = item
                .as_f64()
                .ok_or_else(|| invalid_field(config, &field, "expected finite number elements"))?;
            let val = num as f32;
            if !val.is_finite() {
                return Err(invalid_field(
                    config,
                    &field,
                    "tree threshold/leaf value must be finite in f32",
                ));
            }
            Ok(val)
        })
        .collect()
}

fn parse_bool_array(
    config: &SignalConfig,
    obj: &serde_json::Map<String, Value>,
    tree_idx: usize,
    key: &str,
) -> Result<Vec<bool>, BuildError> {
    let field = format!("trees[{tree_idx}].{key}");
    let Some(value) = obj.get(key) else {
        return Err(BuildError::MissingField {
            signal: config.id.clone(),
            field,
        });
    };
    let Some(items) = value.as_array() else {
        return Err(invalid_field(
            config,
            &field,
            "expected an array of booleans",
        ));
    };
    items
        .iter()
        .map(|item| {
            if let Some(b) = item.as_bool() {
                Ok(b)
            } else if let Some(n) = item.as_u64() {
                match n {
                    0 => Ok(false),
                    1 => Ok(true),
                    _ => Err(invalid_field(
                        config,
                        &field,
                        "expected boolean or 0/1 elements",
                    )),
                }
            } else {
                Err(invalid_field(
                    config,
                    &field,
                    "expected boolean or 0/1 elements",
                ))
            }
        })
        .collect()
}

fn verify_tree_acyclic(
    config: &SignalConfig,
    tree_idx: usize,
    nodes: &[TreeNode],
    root: usize,
    n_nodes: usize,
) -> Result<(), BuildError> {
    // 0 = unvisited, 1 = on current DFS stack, 2 = verified acyclic
    let mut state = vec![0u8; n_nodes];
    let mut stack = Vec::new();
    for start in 0..n_nodes {
        if state[start] != 0 {
            continue;
        }
        stack.push((start, false));
        while let Some((local_idx, expanded)) = stack.pop() {
            if expanded {
                state[local_idx] = 2;
                continue;
            }
            match state[local_idx] {
                2 => continue,
                1 => {
                    return Err(invalid_field(
                        config,
                        &format!("trees[{tree_idx}]"),
                        "tree contains a cycle",
                    ));
                }
                _ => {
                    state[local_idx] = 1;
                    stack.push((local_idx, true));
                    let node = nodes[root + local_idx];
                    if !node.is_leaf() {
                        let left_local = (node.left as usize) - root;
                        let right_local = (node.right as usize) - root;
                        stack.push((right_local, false));
                        stack.push((left_local, false));
                    }
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn build_tree_ensemble_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let id = required_id(config)?;
    let mut dependencies = required_signal_id_array_param(config, "signals")?;
    let base_margin = optional_f64_param(config, "base_margin")?.unwrap_or(0.0);
    if !base_margin.is_finite() {
        return Err(invalid_field(
            config,
            "base_margin",
            "base_margin must be finite",
        ));
    }
    let allow_missing = optional_bool_param(config, "allow_missing", false)?;
    let link = match config.params.get("link") {
        None => LinkFunction::Identity,
        Some(value) => {
            let Some(raw) = value.as_str() else {
                return Err(invalid_field(config, "link", "expected a string"));
            };
            LinkFunction::parse(&config.id, raw)?
        }
    };

    let Some(trees_value) = config.params.get("trees") else {
        return Err(BuildError::MissingField {
            signal: config.id.clone(),
            field: "trees".to_owned(),
        });
    };
    let Some(trees_array) = trees_value.as_array() else {
        return Err(invalid_field(config, "trees", "expected an array of trees"));
    };

    let mut nodes = Vec::new();
    let mut tree_roots = Vec::with_capacity(trees_array.len());
    let num_features = dependencies.len();

    for (tree_idx, tree_val) in trees_array.iter().enumerate() {
        let Some(obj) = tree_val.as_object() else {
            return Err(invalid_field(
                config,
                &format!("trees[{tree_idx}]"),
                "expected a tree object",
            ));
        };
        let split_indices = parse_i64_array(config, obj, tree_idx, "split_indices")?;
        let split_conditions = parse_f32_array(config, obj, tree_idx, "split_conditions")?;
        let left_children = parse_i64_array(config, obj, tree_idx, "left_children")?;
        let right_children = parse_i64_array(config, obj, tree_idx, "right_children")?;
        let default_left = parse_bool_array(config, obj, tree_idx, "default_left")?;

        let n_nodes = left_children.len();
        if n_nodes == 0 {
            return Err(invalid_field(
                config,
                &format!("trees[{tree_idx}]"),
                "tree must contain at least one node",
            ));
        }
        if split_indices.len() != n_nodes
            || split_conditions.len() != n_nodes
            || right_children.len() != n_nodes
            || default_left.len() != n_nodes
        {
            return Err(invalid_field(
                config,
                &format!("trees[{tree_idx}]"),
                "tree node arrays must have equal lengths",
            ));
        }

        let root = nodes.len();
        if root
            .checked_add(n_nodes)
            .is_none_or(|end| end >= LEAF_CHILD as usize)
        {
            return Err(invalid_field(
                config,
                "trees",
                "total node count exceeds maximum supported size",
            ));
        }
        tree_roots.push(root);

        for i in 0..n_nodes {
            let left_raw = left_children[i];
            let right_raw = right_children[i];
            if left_raw == -1 && right_raw == -1 {
                nodes.push(TreeNode {
                    feature_idx: 0,
                    left: LEAF_CHILD,
                    right: LEAF_CHILD,
                    default_left: false,
                    value: split_conditions[i],
                });
                continue;
            }
            let (Ok(left_local), Ok(right_local)) =
                (usize::try_from(left_raw), usize::try_from(right_raw))
            else {
                return Err(invalid_field(
                    config,
                    &format!("trees[{tree_idx}]"),
                    format!(
                        "node {i} has invalid child indices ({left_raw}, {right_raw}) for {n_nodes} nodes"
                    ),
                ));
            };
            if left_local >= n_nodes || right_local >= n_nodes {
                return Err(invalid_field(
                    config,
                    &format!("trees[{tree_idx}]"),
                    format!(
                        "node {i} has invalid child indices ({left_raw}, {right_raw}) for {n_nodes} nodes"
                    ),
                ));
            }
            let feat_raw = split_indices[i];
            let Ok(feat_idx) = usize::try_from(feat_raw) else {
                return Err(invalid_field(
                    config,
                    &format!("trees[{tree_idx}].split_indices"),
                    format!(
                        "node {i} split_index {feat_raw} out of range for {num_features} signals"
                    ),
                ));
            };
            if feat_idx >= num_features {
                return Err(invalid_field(
                    config,
                    &format!("trees[{tree_idx}].split_indices"),
                    format!(
                        "node {i} split_index {feat_raw} out of range for {num_features} signals"
                    ),
                ));
            }
            nodes.push(TreeNode {
                feature_idx: feat_idx as u32,
                left: (root + left_local) as u32,
                right: (root + right_local) as u32,
                default_left: default_left[i],
                value: split_conditions[i],
            });
        }

        verify_tree_acyclic(config, tree_idx, &nodes, root, n_nodes)?;
    }

    let feature_buf = vec![None; num_features];
    let inputs = dependencies.iter().cloned().map(Dependency::new).collect();
    let clock = match config.params.get("clock") {
        None | Some(Value::Null) => None,
        Some(Value::String(raw)) => {
            let clock_id = SignalId::from(raw.as_str());
            dependencies.push(clock_id.clone());
            Some(Dependency::new(clock_id))
        }
        Some(_) => {
            return Err(invalid_field(config, "clock", "must be a signal id string"));
        }
    };
    let mut signal = TreeEnsembleSignal {
        id,
        inputs,
        clock,
        dependencies,
        nodes,
        tree_roots,
        base_margin,
        link,
        allow_missing,
        feature_buf,
        propagation: PropagationGate::default(),
        value: SignalValue::default(),
        is_valid: false,
    };

    // Initialize immediately when ungated and there are no feature dependencies
    // (constant ensemble) or when missing inputs are allowed.
    if signal.clock.is_none() && (signal.inputs.is_empty() || signal.allow_missing) {
        let initial = signal.evaluate_features(&signal.feature_buf);
        signal.set_number_and_validity(initial);
    }

    Ok(Box::new(signal))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{
        apply_book, assert_notification, assert_signal_number_close, signal_config,
    };
    use crate::{SignalGraph, SignalRegistry};
    use monte_core::Side;
    use monte_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::json;

    fn sample_two_tree_param() -> Value {
        // Tree 0: if f0 < 10.0 -> leaf 1.5, else -> (if f1 < 20.0 -> leaf 2.5, else -> leaf 3.5)
        //         missing on f0 goes right (default_left = false), missing on f1 goes left (default_left = true)
        // Tree 1: if f0 < 12.0 -> leaf -0.5, else -> leaf 0.25 (default_left = true)
        json!([
            {
                "split_indices": [0, 0, 1, 0, 0],
                "split_conditions": [10.0, 1.5, 20.0, 2.5, 3.5],
                "left_children": [1, -1, 3, -1, -1],
                "right_children": [2, -1, 4, -1, -1],
                "default_left": [false, false, true, false, false]
            },
            {
                "split_indices": [0, 0, 0],
                "split_conditions": [12.0, -0.5, 0.25],
                "left_children": [1, -1, -1],
                "right_children": [2, -1, -1],
                "default_left": [true, false, false]
            }
        ])
    }

    #[test]
    fn clock_gates_tree_evaluation() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "Midpoint:a",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.A".to_owned()))],
                ),
                signal_config(
                    "Midpoint:b",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.B".to_owned()))],
                ),
                signal_config(
                    "TimeClock:t",
                    "TimeClock",
                    vec![("interval_seconds", Value::from(0.1))],
                ),
                signal_config(
                    "TreeEnsemble:gated",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!(["Midpoint:a", "Midpoint:b"])),
                        ("trees", sample_two_tree_param()),
                        ("clock", Value::String("TimeClock:t".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let id = SignalId::from("TreeEnsemble:gated");
        // Book updates without clock tick should NOT evaluate the ensemble.
        apply_book(&mut runtime, "EX.A", 8.0, 10.0); // mid = 9.0
        apply_book(&mut runtime, "EX.B", 18.0, 20.0); // mid = 19.0
        assert!(!runtime.is_valid(&id));

        // Clock tick evaluates trees: f0=9 < 10 -> 1.5, f0=9 < 12 -> -0.5 => 1.0
        runtime.on_time_clock(100_000_000, &[100_000_000]);
        assert!(runtime.is_valid(&id));
        assert_signal_number_close(&runtime, "TreeEnsemble:gated", 1.0);
        runtime.on_time_clock_cleanup();

        // Subsequent book update holds previous output until next clock tick.
        apply_book(&mut runtime, "EX.A", 14.0, 16.0); // mid = 15.0
        assert_signal_number_close(&runtime, "TreeEnsemble:gated", 1.0);

        // Next clock tick recomputes: f0=15 >= 10, f1=19 < 20 -> 2.5; f0=15 >= 12 -> 0.25 => 2.75
        runtime.on_time_clock(200_000_000, &[100_000_000]);
        assert_signal_number_close(&runtime, "TreeEnsemble:gated", 2.75);
    }

    #[test]
    fn evaluates_trees_and_strict_less_than_boundary() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "Midpoint:a",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.A".to_owned()))],
                ),
                signal_config(
                    "Midpoint:b",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.B".to_owned()))],
                ),
                signal_config(
                    "TreeEnsemble:m",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!(["Midpoint:a", "Midpoint:b"])),
                        ("trees", sample_two_tree_param()),
                        ("base_margin", json!(0.5)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        // Only one input valid -> ensemble remains invalid when allow_missing = false.
        apply_book(&mut runtime, "EX.A", 9.0, 10.0); // midpoint = 9.5
        assert!(!runtime.is_valid(&SignalId::from("TreeEnsemble:m")));

        // Both valid: f0 = 9.5 (< 10.0 -> 1.5, < 12.0 -> -0.5), base = 0.5 => 1.5
        let updates = apply_book(&mut runtime, "EX.B", 24.0, 26.0); // midpoint = 25.0
        assert_notification(&updates, "TreeEnsemble:m", true, true);
        assert_signal_number_close(&runtime, "TreeEnsemble:m", 1.5);

        // Exact boundary f0 = 10.0: strict `<` routes RIGHT (not < 10.0), f1 = 25.0 (>= 20.0 -> 3.5);
        // tree 1: 10.0 < 12.0 -> -0.5; base = 0.5 => 3.5
        let updates = apply_book(&mut runtime, "EX.A", 9.5, 10.5);
        assert_notification(&updates, "TreeEnsemble:m", true, false);
        assert_signal_number_close(&runtime, "TreeEnsemble:m", 3.5);

        // f0 = 12.0: tree 0 right->right (3.5), tree 1 right (0.25), base = 0.5 => 4.25
        apply_book(&mut runtime, "EX.A", 11.5, 12.5);
        assert_signal_number_close(&runtime, "TreeEnsemble:m", 4.25);

        // f1 = 19.0 (< 20.0 -> 2.5), f0 = 12.0 (tree 1 -> 0.25), base = 0.5 => 3.25
        apply_book(&mut runtime, "EX.B", 18.0, 20.0);
        assert_signal_number_close(&runtime, "TreeEnsemble:m", 3.25);
    }

    #[test]
    fn strict_mode_invalidates_and_recovers_mid_stream() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "Midpoint:a",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.A".to_owned()))],
                ),
                signal_config(
                    "Midpoint:b",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.B".to_owned()))],
                ),
                signal_config(
                    "Expression:cond",
                    "Expression",
                    vec![
                        ("expression", json!("s0 < 30")),
                        ("signals", json!(["Midpoint:b"])),
                    ],
                ),
                signal_config("Invalid:inv", "Invalid", vec![]),
                signal_config(
                    "Cond:gated_b",
                    "Cond",
                    vec![
                        ("condition", json!("Expression:cond")),
                        ("signal_if_true", json!("Midpoint:b")),
                        ("signal_if_false", json!("Invalid:inv")),
                    ],
                ),
                signal_config(
                    "TreeEnsemble:strict",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!(["Midpoint:a", "Cond:gated_b"])),
                        ("trees", sample_two_tree_param()),
                        ("base_margin", json!(0.5)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        apply_book(&mut runtime, "EX.A", 11.5, 12.5); // f0 = 12.0
        let updates = apply_book(&mut runtime, "EX.B", 24.0, 26.0); // f1 = 25.0 (< 30 -> valid)
        assert_notification(&updates, "TreeEnsemble:strict", true, true);
        assert_signal_number_close(&runtime, "TreeEnsemble:strict", 4.25);

        // Gate trips (f1 = 35.0 >= 30 -> Cond becomes invalid) -> strict ensemble invalidates
        let updates = apply_book(&mut runtime, "EX.B", 34.0, 36.0);
        assert_notification(&updates, "TreeEnsemble:strict", false, true);
        assert!(!runtime.is_valid(&SignalId::from("TreeEnsemble:strict")));

        // Gate recovers (f1 = 19.0 < 30 -> Cond valid again) -> strict ensemble recovers
        let updates = apply_book(&mut runtime, "EX.B", 18.0, 20.0);
        assert_notification(&updates, "TreeEnsemble:strict", true, true);
        assert_signal_number_close(&runtime, "TreeEnsemble:strict", 3.25);
    }

    #[test]
    fn allow_missing_starts_valid_and_routes_both_default_directions() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "Midpoint:a",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.A".to_owned()))],
                ),
                signal_config(
                    "Midpoint:b",
                    "Midpoint",
                    vec![("instrument", Value::String("EX.B".to_owned()))],
                ),
                signal_config(
                    "TreeEnsemble:m",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!(["Midpoint:a", "Midpoint:b"])),
                        ("trees", sample_two_tree_param()),
                        ("base_margin", json!(0.5)),
                        ("allow_missing", json!(true)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        // Starts valid on all-missing path:
        // Tree 0: f0=missing -> default_left=false -> right (node 2), f1=missing -> default_left=true -> left (2.5)
        // Tree 1: f0=missing -> default_left=true -> left (-0.5)
        // Total: 0.5 + 2.5 - 0.5 = 2.5
        assert!(runtime.is_valid(&SignalId::from("TreeEnsemble:m")));
        assert_signal_number_close(&runtime, "TreeEnsemble:m", 2.5);

        // EX.A valid (15.0), EX.B still invalid (missing):
        // Tree 0: f0=15.0 -> right (node 2), f1=missing -> default_left=true -> left (leaf 2.5)
        // Tree 1: f0=15.0 -> right (leaf 0.25)
        // Total: 0.5 + 2.5 + 0.25 = 3.25
        let updates = apply_book(&mut runtime, "EX.A", 14.0, 16.0);
        assert_notification(&updates, "TreeEnsemble:m", true, false);
        assert_signal_number_close(&runtime, "TreeEnsemble:m", 3.25);

        // Now EX.B becomes valid (25.0 >= 20.0 -> leaf 3.5) -> 0.5 + 3.5 + 0.25 = 4.25
        let updates = apply_book(&mut runtime, "EX.B", 24.0, 26.0);
        assert_notification(&updates, "TreeEnsemble:m", true, false);
        assert_signal_number_close(&runtime, "TreeEnsemble:m", 4.25);
    }

    #[test]
    fn f64_to_f32_split_boundary_matches_xgboost() {
        // 1.0 - 1e-10 is strictly < 1.0 in f64, but rounds to 1.0_f32, so XGBoost
        // (and TreeEnsemble) routes it RIGHT on `< 1.0`.
        let tree = json!([{
            "split_indices": [0, 0, 0],
            "split_conditions": [1.0, -1.0, 1.0],
            "left_children": [1, -1, -1],
            "right_children": [2, -1, -1],
            "default_left": [1, 0, 0]
        }]);
        let runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "Constant:near_one",
                    "Constant",
                    vec![("value", json!(1.0 - 1e-10))],
                ),
                signal_config(
                    "TreeEnsemble:b",
                    "TreeEnsemble",
                    vec![("signals", json!(["Constant:near_one"])), ("trees", tree)],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert!(runtime.is_valid(&SignalId::from("TreeEnsemble:b")));
        assert_signal_number_close(&runtime, "TreeEnsemble:b", 1.0);
    }

    #[test]
    fn logistic_exp_empty_trees_and_overflow_handling() {
        let constant_tree = json!([{
            "split_indices": [0],
            "split_conditions": [0.0],
            "left_children": [-1],
            "right_children": [-1],
            "default_left": [false]
        }]);
        let runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TreeEnsemble:log_pos",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!([])),
                        ("trees", constant_tree.clone()),
                        ("base_margin", json!(2.0)),
                        ("link", json!("logistic")),
                    ],
                ),
                signal_config(
                    "TreeEnsemble:log_neg",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!([])),
                        ("trees", constant_tree.clone()),
                        ("base_margin", json!(-2.0)),
                        ("link", json!("logistic")),
                    ],
                ),
                signal_config(
                    "TreeEnsemble:log_extreme_neg",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!([])),
                        ("trees", constant_tree.clone()),
                        ("base_margin", json!(-720.0)),
                        ("link", json!("logistic")),
                    ],
                ),
                signal_config(
                    "TreeEnsemble:exp",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!([])),
                        ("trees", constant_tree.clone()),
                        ("base_margin", json!(1.0)),
                        ("link", json!("exp")),
                    ],
                ),
                signal_config(
                    "TreeEnsemble:exp_overflow",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!([])),
                        ("trees", constant_tree),
                        ("base_margin", json!(1000.0)),
                        ("link", json!("exp")),
                    ],
                ),
                signal_config(
                    "TreeEnsemble:empty",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!([])),
                        ("trees", json!([])),
                        ("base_margin", json!(3.5)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert_signal_number_close(
            &runtime,
            "TreeEnsemble:log_pos",
            1.0 / (1.0 + libm::exp(-2.0)),
        );
        assert_signal_number_close(
            &runtime,
            "TreeEnsemble:log_neg",
            1.0 / (1.0 + libm::exp(2.0)),
        );
        // Subnormal positive value in (-745, -709.78) instead of underflowing early.
        let extreme = runtime
            .signal_value(&SignalId::from("TreeEnsemble:log_extreme_neg"))
            .and_then(|v| v.as_f64())
            .unwrap();
        assert!(extreme > 0.0 && extreme < 1e-300);

        assert_signal_number_close(&runtime, "TreeEnsemble:exp", libm::exp(1.0));
        assert!(!runtime.is_valid(&SignalId::from("TreeEnsemble:exp_overflow")));
        assert_signal_number_close(&runtime, "TreeEnsemble:empty", 3.5);
    }

    #[test]
    fn updates_during_after_packet_cleanup() {
        let impulse_tree = json!([{
            "split_indices": [0, 0, 0],
            "split_conditions": [0.5, 0.0, 10.0],
            "left_children": [1, -1, -1],
            "right_children": [2, -1, -1],
            "default_left": [true, false, false]
        }]);
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TradeAttrImpulse:qty",
                    "TradeAttrImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "TreeEnsemble:imp",
                    "TreeEnsemble",
                    vec![
                        ("signals", json!(["TradeAttrImpulse:qty"])),
                        ("trees", impulse_tree),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            TradeUpdate::new(100, Side::Buy, 50.0, 2.0),
        ));
        assert_signal_number_close(&runtime, "TreeEnsemble:imp", 10.0);

        // After-packet resets TradeAttrImpulse to 0.0 -> TreeEnsemble should reset to 0.0
        let cleanup = runtime.on_after_packet();
        assert_notification(&cleanup, "TreeEnsemble:imp", true, false);
        assert_signal_number_close(&runtime, "TreeEnsemble:imp", 0.0);
    }

    #[test]
    fn rejects_invalid_tree_configs() {
        let registry = SignalRegistry::with_builtins();
        let x = signal_config("Constant:x", "Constant", vec![("value", json!(1.0))]);

        let cases: Vec<(&str, Vec<(&str, Value)>, &str)> = vec![
            (
                "TreeEnsemble:bad_feat",
                vec![
                    ("signals", json!(["Constant:x"])),
                    (
                        "trees",
                        json!([{
                            "split_indices": [1, 0, 0],
                            "split_conditions": [0.0, 1.0, 2.0],
                            "left_children": [1, -1, -1],
                            "right_children": [2, -1, -1],
                            "default_left": [true, false, false]
                        }]),
                    ),
                ],
                "split_index 1 out of range",
            ),
            (
                "TreeEnsemble:cycle",
                vec![
                    ("signals", json!(["Constant:x"])),
                    (
                        "trees",
                        json!([{
                            "split_indices": [0, 0],
                            "split_conditions": [0.0, 0.0],
                            "left_children": [1, 0],
                            "right_children": [1, 0],
                            "default_left": [true, true]
                        }]),
                    ),
                ],
                "cycle",
            ),
            (
                "TreeEnsemble:unreachable_cycle",
                vec![
                    ("signals", json!(["Constant:x"])),
                    (
                        "trees",
                        json!([{
                            "split_indices": [0, 0, 0],
                            "split_conditions": [1.0, 0.0, 0.0],
                            "left_children": [-1, 2, 1],
                            "right_children": [-1, 2, 1],
                            "default_left": [false, true, true]
                        }]),
                    ),
                ],
                "cycle",
            ),
            (
                "TreeEnsemble:partial_leaf",
                vec![
                    ("signals", json!(["Constant:x"])),
                    (
                        "trees",
                        json!([{
                            "split_indices": [0, 0],
                            "split_conditions": [0.0, 1.0],
                            "left_children": [-1, -1],
                            "right_children": [1, -1],
                            "default_left": [false, false]
                        }]),
                    ),
                ],
                "invalid child indices",
            ),
            (
                "TreeEnsemble:f32_overflow",
                vec![
                    ("signals", json!(["Constant:x"])),
                    (
                        "trees",
                        json!([{
                            "split_indices": [0],
                            "split_conditions": [1e40],
                            "left_children": [-1],
                            "right_children": [-1],
                            "default_left": [false]
                        }]),
                    ),
                ],
                "finite in f32",
            ),
            (
                "TreeEnsemble:empty_tree",
                vec![
                    ("signals", json!(["Constant:x"])),
                    (
                        "trees",
                        json!([{
                            "split_indices": [],
                            "split_conditions": [],
                            "left_children": [],
                            "right_children": [],
                            "default_left": []
                        }]),
                    ),
                ],
                "at least one node",
            ),
            (
                "TreeEnsemble:bad_link",
                vec![
                    ("signals", json!([])),
                    ("trees", json!([])),
                    ("link", json!("softmax")),
                ],
                "unsupported link",
            ),
        ];

        for (id, params, expected_substr) in cases {
            let err = SignalGraph::from_configs(
                &[x.clone(), signal_config(id, "TreeEnsemble", params)],
                &registry,
            )
            .unwrap_err();
            assert!(
                err.to_string().contains(expected_substr),
                "case {id}: expected '{expected_substr}' in '{err}'"
            );
        }
    }
}
