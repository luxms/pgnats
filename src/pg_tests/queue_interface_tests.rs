// Queue-interface unit tests for the deadlock fix (finding G/E).
//
// These exercise the FROZEN launcher-branch interfaces from INTERFACES.md:
//   - `RingQueue::try_recv_into(&mut [u8]) -> Result<Option<usize>, RingError>`
//   - `dsm_queue_size(requested: usize) -> anyhow::Result<usize>`
//
// Neither symbol exists on v2.1.0: this module is gated behind the
// `launcher-fix` Cargo feature (added in this branch) and is only compiled
// once the fix/launcher branch lands. Run with:
//
//   cargo pgrx test pg17 --no-default-features \
//     --features pg17,kv,object_store,sub,launcher-fix
//
// The tests intentionally avoid naming `RingError` (so they only depend on the
// method name and return shape, not the error type's location).

// Keep test-only lint allowances outside the pg_schema macro's module body.
#[cfg(any(test, feature = "pg_test"))]
#[allow(clippy::expect_used, clippy::indexing_slicing)]
#[pgrx::prelude::pg_schema]
mod tests {
    use pgrx::pg_test;

    use crate::bgw::ring_queue::RingQueue;

    const CAPACITY: usize = 256;

    /// Drain one message into `out`; return its bytes, or None if empty.
    fn recv_one<const N: usize>(q: &mut RingQueue<N>, out: &mut [u8]) -> Option<Vec<u8>> {
        match q.try_recv_into(out) {
            Ok(Some(n)) => Some(out[..n].to_vec()),
            Ok(None) => None,
            Err(_) => None,
        }
    }

    #[pg_test]
    fn test_try_recv_into_empty_returns_none() {
        let mut q = RingQueue::<CAPACITY>::default();
        let mut out = [0u8; CAPACITY];
        let res = q.try_recv_into(&mut out);
        assert!(res.is_ok(), "empty queue must return Ok");
        assert!(matches!(res, Ok(None)), "empty queue must return Ok(None)");
    }

    #[pg_test]
    fn test_try_recv_into_roundtrip() {
        let mut q = RingQueue::<CAPACITY>::default();
        let payload = b"hello, ring queue";
        q.try_send(payload).ok().expect("try_send must succeed");
        let mut out = [0u8; CAPACITY];
        let got = recv_one(&mut q, &mut out);
        assert_eq!(got.as_deref(), Some(payload.as_slice()));
    }

    #[pg_test]
    fn test_try_recv_into_drains_in_order() {
        let mut q = RingQueue::<CAPACITY>::default();
        let msgs: [&[u8]; 3] = [b"first", b"second", b"third"];
        for m in &msgs {
            q.try_send(m).ok().expect("try_send must succeed");
        }
        for m in &msgs {
            let mut out = [0u8; CAPACITY];
            let got = recv_one(&mut q, &mut out);
            assert_eq!(
                got.as_deref(),
                Some(*m),
                "messages must drain in FIFO order"
            );
        }
        let mut out = [0u8; CAPACITY];
        assert!(
            matches!(q.try_recv_into(&mut out), Ok(None)),
            "queue must be empty after draining all messages"
        );
    }

    #[pg_test]
    fn test_try_recv_into_small_buffer_does_not_panic() {
        // The frozen interface validates bounds before copying; a too-small
        // output buffer must not panic. The exact error/None shape is left
        // unspecified in the contract, so only assert "no panic + no OOB".
        let mut q = RingQueue::<CAPACITY>::default();
        let payload = [0xABu8; 64];
        q.try_send(&payload).ok().expect("try_send must succeed");
        let mut tiny = [0u8; 4];
        let _ = q.try_recv_into(&mut tiny); // must not panic
    }

    #[pg_test]
    fn test_dsm_queue_size_matrix() {
        // size = max(requested, shm_mq_minimum_size) + checked header/DSM
        // overhead, erroring on overflow. Assert only the contract's
        // properties (>= requested, monotonic, overflow -> Err).
        let cases = [0usize, 1, 63, 64, 8192];
        let mut prev = 0usize;
        for &req in &cases {
            let got = crate::bgw::dsm_queue_size(req);
            assert!(
                got.is_ok(),
                "dsm_queue_size({req}) unexpectedly errored: {got:?}"
            );
            if let Ok(size) = got {
                assert!(size >= req, "dsm_queue_size({req}) = {size} < requested");
                assert!(size > 0, "dsm_queue_size({req}) must be > 0");
                assert!(
                    size >= prev,
                    "dsm_queue_size must be non-decreasing: {prev} -> {size}"
                );
                prev = size;
            }
        }
        // usize::MAX must overflow the checked arithmetic.
        assert!(
            crate::bgw::dsm_queue_size(usize::MAX).is_err(),
            "dsm_queue_size(usize::MAX) must error"
        );
    }
}
