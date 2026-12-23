//! Exercise the public factory API from outside monte-signals.
use monte_config::SignalConfig;
use monte_core::SignalId;
use monte_signals::{
    BuildError, Signal, SignalFactory, SignalGraph, SignalRegistry, SignalValue, required_id,
};
use std::cell::Cell;
use std::rc::Rc;

#[derive(Default)]
struct CountingFactory {
    outputs: Rc<Cell<u32>>,
}

impl SignalFactory for CountingFactory {
    fn build(&mut self, config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
        self.outputs.set(self.outputs.get() + 1);
        Ok(Box::new(Output {
            id: required_id(config)?,
            outputs: self.outputs.clone(),
        }))
    }
}

struct Output {
    id: SignalId,
    outputs: Rc<Cell<u32>>,
}

impl Signal for Output {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn value(&self) -> SignalValue {
        SignalValue::Number(self.outputs.get().into())
    }

    fn is_valid(&self) -> bool {
        true
    }
}

#[test]
fn factory_state_is_shared_only_within_one_graph_and_registered_type() {
    let mut registry = SignalRegistry::new();
    registry.register_factory::<CountingFactory>("A");
    registry.register_factory::<CountingFactory>("B");
    let configs =
        [("first", "A"), ("second", "A"), ("third", "B")].map(|(id, name)| SignalConfig {
            id: Some(SignalId::from(id)),
            signal_type: Some(name.to_owned()),
            params: Default::default(),
        });

    for _ in 0..2 {
        let graph = SignalGraph::from_configs(&configs, &registry).unwrap();
        for (id, count) in [("first", 2.0), ("second", 2.0), ("third", 1.0)] {
            let snapshot = graph.signal_snapshot(&SignalId::from(id)).unwrap();
            assert_eq!(snapshot.value, SignalValue::Number(count));
        }
    }
}
