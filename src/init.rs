use pgrx::prelude::*;

use crate::ctx::CTX;

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    crate::guc::init();

    #[cfg(all(feature = "sub", not(feature = "pg_test")))]
    crate::bgw::init_background_worker_launcher();

    #[cfg(any(test, feature = "pg_test"))]
    crate::pg_tests::bgw_tests::init_test_shared_memory();

    // SAFETY:
    // Registers a process-exit callback. Function pointer has static lifetime
    // and does not capture Rust-managed state.
    unsafe {
        pg_sys::on_proc_exit(Some(extension_exit_callback), pg_sys::Datum::from(0));
    }
}

#[pg_guard]
pub extern "C-unwind" fn _PG_fini() {
    CTX.with_borrow_mut(|ctx| {
        ctx.rt.block_on(async {
            let res = ctx.nats_connection.invalidate_connection().await;
            tokio::task::yield_now().await;
            res
        })
    })
}

unsafe extern "C-unwind" fn extension_exit_callback(_: i32, _: pg_sys::Datum) {
    CTX.with_borrow_mut(|ctx| {
        ctx.rt.block_on(async {
            let res = ctx.nats_connection.invalidate_connection().await;
            tokio::task::yield_now().await;
            res
        })
    })
}
