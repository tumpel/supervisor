mod boot;
mod bounded;
mod check;
mod dir;
mod enrol;
mod exchange;
mod fd_store;
mod firecracker;
mod guest_drive;
mod harness_result;
mod images;
mod install;
pub mod layers;
mod lifecycle;
mod persona_files;
mod pool;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the lifecycle keeps Health from task 6 of #177")
)]
mod pressure;
mod report;
mod run;
mod snapshot;
mod store;
mod telemetry;
mod update;
mod usage;

pub use boot::BootOrder;
pub use check::check;
pub use dir::supervisor_dir;
pub use enrol::enrol;
pub use exchange::{Answer, Answers};
pub use fd_store::{
    keep as keep_descriptor, received as received_descriptors, restored as restored_descriptors, take_notify_socket,
};
pub use firecracker::{Firecracker, FirecrackerBox, VsockGuest};
pub use images::{ImageOrder, Refusal};
pub use install::{install, Enrolment};
pub use lifecycle::{
    BoxTurn, Budgets, Command, Guest, IdleGate, Input, Lifecycle, Machine, Settings, SnapshotOrder, Taken, Vmm,
};
pub use pool::{Disk, PoolExhausted, Size, Tap, TapPool};
pub use report::report;
pub use run::{run, Failure, RunFailure, Stopped};
pub use snapshot::{Entry, Ext4Upper, Kind, Manifest, Scan, Upper};
pub use store::{HttpStore, Store, TransferError};
pub use telemetry::{install as install_telemetry, Telemetry};

#[cfg(test)]
mod test_http;
#[cfg(test)]
mod test_logs;
