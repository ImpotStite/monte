//! One bounded worker per live session. The signer retains the key, seed,
//! counter and repeat checks. Only a single-use nonce goes to the worker,
//! boxed so moving it through queues never copies its bytes into channel slots.

use super::{LighterSigner, Nonce, PrecomputedCommitment};
use futures_util::FutureExt;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread::{self, JoinHandle};
use tokio::sync::mpsc;

pub(in crate::lighter) struct Refill {
    jobs: Option<SyncSender<Nonce>>,
    results: mpsc::Receiver<PrecomputedCommitment>,
    worker: Option<JoinHandle<()>>,
    // Key slots are fixed before the session starts, including across reconnects.
    pending: Option<usize>,
}

impl Refill {
    pub(in crate::lighter) fn new() -> Result<Self, String> {
        let (jobs, input) = sync_channel(1);
        let (output, results) = mpsc::channel(1);
        let worker = thread::Builder::new()
            .name("lighter-refill".into())
            .spawn(move || {
                for nonce in input {
                    // One job outstanding, so a full channel is an invariant
                    // violation. Close it on failure; never block shutdown.
                    if output
                        .try_send(PrecomputedCommitment::compute(nonce))
                        .is_err()
                    {
                        break;
                    }
                }
            })
            .map_err(|e| format!("cannot start Lighter refill worker: {e}"))?;
        Ok(Self {
            jobs: Some(jobs),
            results,
            worker: Some(worker),
            pending: None,
        })
    }

    pub(in crate::lighter) fn busy(&self) -> bool {
        self.pending.is_some()
    }

    pub(in crate::lighter) fn start(
        &mut self,
        key: usize,
        signer: &mut LighterSigner,
    ) -> Result<(), String> {
        if self.busy() || !signer.needs_precompute() {
            return Err("unexpected Lighter refill request".into());
        }
        let nonce = signer.next_precompute_nonce()?;
        self.jobs
            .as_ref()
            .expect("worker alive until drop")
            .try_send(nonce)
            .map_err(|_| "Lighter refill worker unavailable".to_owned())?;
        self.pending = Some(key);
        Ok(())
    }

    // Commands and socket events can win select even with a result queued.
    // Consume it before signing, without waiting for unfinished work.
    pub(in crate::lighter) fn try_next(
        &mut self,
    ) -> Result<Option<(usize, PrecomputedCommitment)>, String> {
        if !self.busy() {
            return Ok(None);
        }
        // try_recv can park during a concurrent send. Poll once even if
        // the command used up this task's cooperative budget.
        tokio::task::unconstrained(self.next())
            .now_or_never()
            .transpose()
    }

    // recv is cancellation-safe. A command or disconnect winning select
    // leaves both the job and its destination intact.
    pub(in crate::lighter) async fn next(
        &mut self,
    ) -> Result<(usize, PrecomputedCommitment), String> {
        let item = self
            .results
            .recv()
            .await
            .ok_or("Lighter refill worker stopped")?;
        let key = self
            .pending
            .take()
            .ok_or("unexpected Lighter refill result")?;
        Ok((key, item))
    }
}

#[cfg(test)]
impl Refill {
    // Drive a single job synchronously so tests control when it becomes ready.
    pub(in crate::lighter) fn controlled() -> (Self, impl FnOnce()) {
        let (jobs, input) = sync_channel(1);
        let (output, results) = mpsc::channel(1);
        let finish = move || {
            let nonce = input.try_recv().unwrap();
            assert!(
                output
                    .try_send(PrecomputedCommitment::compute(nonce))
                    .is_ok()
            );
        };
        (
            Self {
                jobs: Some(jobs),
                results,
                worker: None,
                pending: None,
            },
            finish,
        )
    }
}

impl Drop for Refill {
    fn drop(&mut self) {
        self.jobs.take();
        self.results.close();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{TEST_KEY, TEST_PUBLIC_KEY};
    use super::super::{PRECOMPUTE_POOL_SIZE, verify};
    use super::*;

    fn verifies(message: &[u8; 40], signature: &[u8]) -> bool {
        let public = hex::decode(TEST_PUBLIC_KEY).unwrap().try_into().unwrap();
        verify(&public, message, signature.try_into().unwrap())
    }

    #[tokio::test]
    async fn unfinished_refill_survives_cancelled_wait_and_empty_pool_fallback() {
        let mut signer = LighterSigner::new(TEST_KEY).unwrap();
        let (mut refill, finish) = Refill::controlled();
        refill.start(1, &mut signer).unwrap();
        assert!(refill.start(0, &mut signer).is_err());
        {
            let wait = std::pin::pin!(refill.next());
            assert!(futures_util::poll!(wait).is_pending());
        }
        assert!(refill.busy());
        assert!(refill.try_next().unwrap().is_none());
        let message = [1; 40];
        let fallback = signer.sign(&message).unwrap();
        assert!(verifies(&message, &fallback));
        finish();
        let (key, item) = refill.next().await.unwrap();
        assert_eq!(key, 1);
        assert!(!refill.busy());
        assert!(refill.results.is_empty());
        signer.install(item);
        let pooled = signer.sign(&message).unwrap();
        assert!(verifies(&message, &pooled));
        assert_ne!(pooled, fallback);
        assert_eq!(pool_len(&signer), 0);
    }

    fn pool_len(signer: &LighterSigner) -> usize {
        match signer {
            LighterSigner::Ecdsa(key) => key.pool_len(),
            LighterSigner::Schnorr(key) => key.precomputed.len(),
        }
    }

    #[tokio::test]
    async fn refill_stays_bounded_for_either_kind_of_key() {
        let mut refill = Refill::new().unwrap();
        for key in [TEST_KEY, &format!("{:064x}", 1)] {
            let mut signer = LighterSigner::new(key).unwrap();
            for _ in 0..PRECOMPUTE_POOL_SIZE {
                refill.start(0, &mut signer).unwrap();
                let (key, item) = refill.next().await.unwrap();
                assert_eq!(key, 0);
                signer.install(item);
            }
            assert!(!signer.needs_precompute());
            assert!(refill.start(0, &mut signer).is_err());
        }
    }

    #[tokio::test]
    async fn worker_loss_is_reported_and_shutdown_with_pending_work_joins() {
        let mut refill = Refill::new().unwrap();
        refill.jobs.take();
        assert!(refill.next().await.is_err());
        drop(refill);

        let mut signer = LighterSigner::new(TEST_KEY).unwrap();
        let (mut failed, finish) = Refill::controlled();
        failed.start(0, &mut signer).unwrap();
        drop(finish);
        assert!(failed.try_next().is_err());

        let mut refill = Refill::new().unwrap();
        refill.start(0, &mut signer).unwrap();
        drop(refill);
        assert_eq!(pool_len(&signer), 0);
    }
}
