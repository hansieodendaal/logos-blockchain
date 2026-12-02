pub mod backend;
mod browser_access;
pub mod calls;
mod errors;
pub mod handlers;
mod metrics;
mod openapi;
#[cfg(feature = "profiling")]
mod pprof;
#[cfg(feature = "testing-era-boundaries")]
mod proposal_control;
mod queries;
mod responses;
mod routes;
pub mod serializers;
pub mod settings;

#[cfg(all(feature = "profiling", target_os = "windows"))]
compile_error!(
    "The `profiling` feature is not supported on Windows since `pprof` is not available."
);
