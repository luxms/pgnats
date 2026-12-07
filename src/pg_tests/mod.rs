mod api_tests;
#[cfg(feature = "sub")]
mod security_tests;

#[cfg(feature = "sub")]
pub(crate) mod bgw_tests;

#[cfg(feature = "sub")]
mod shm_mq_tests;

// Queue-interface unit tests for the deadlock fix. Only compiled once the
// fix/launcher branch lands (the `try_recv_into` / `dsm_queue_size` symbols
// do not exist on v2.1.0). See tests/deadlock/README.md.
#[cfg(all(feature = "sub", feature = "launcher-fix"))]
mod queue_interface_tests;

mod macros;
