//! The worker node: daemons, harnesses, MCP and machine operator commands.

/// Counts live bytes for a trail worker's memory limit.
#[global_allocator]
static ALLOCATOR: ants_trail::Allocator = ants_trail::Allocator;

pub use ants_operator::entry;
