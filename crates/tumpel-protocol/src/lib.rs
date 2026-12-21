#[allow(
    warnings,
    clippy::all,
    clippy::pedantic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::todo,
    clippy::unimplemented
)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/types.rs"));
}

pub use generated::*;

#[allow(
    warnings,
    clippy::all,
    clippy::pedantic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::todo,
    clippy::unimplemented
)]
pub mod frozen {
    pub mod v43 {
        include!(concat!(env!("OUT_DIR"), "/v43.rs"));
    }
    pub mod v48 {
        include!(concat!(env!("OUT_DIR"), "/v48.rs"));
    }
    pub mod v55 {
        include!(concat!(env!("OUT_DIR"), "/v55.rs"));
    }
    pub mod v56 {
        include!(concat!(env!("OUT_DIR"), "/v56.rs"));
    }
}
