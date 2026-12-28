use std::time::Duration;

use fiber_runtime::{
    CompiledComponent, ExecutionConfig, ExecutionStatus, Runtime, RuntimeErrorStage,
};

fn guest_component(runtime: &Runtime, body: &str) -> CompiledComponent {
    let command = include_str!("fixtures/command.wat").replace("unreachable ;; RUN_BODY", body);
    runtime.compile_bytes(command).unwrap()
}

fn run_guest(runtime: &Runtime, body: &str) -> ExecutionStatus {
    runtime
        .execute(&guest_component(runtime, body), ExecutionConfig::default())
        .unwrap()
        .status
}

#[test]
fn reports_timeout_and_fuel_exhaustion_during_instantiation() {
    let runtime = Runtime::new().unwrap();

    let timed_out = runtime
        .execute(
            &guest_component(&runtime, "i32.const 0"),
            ExecutionConfig::default().timeout(0),
        )
        .unwrap();
    assert!(matches!(timed_out.status, ExecutionStatus::Timedout));
    assert_eq!(timed_out.metrics.execution_time, Duration::ZERO);
    assert!(timed_out.metrics.total_time >= timed_out.metrics.instantiation_time);

    let out_of_fuel = runtime
        .execute(
            &guest_component(&runtime, "i32.const 0"),
            ExecutionConfig::default().fuel_limit(Some(0)),
        )
        .unwrap();
    assert!(matches!(out_of_fuel.status, ExecutionStatus::FuelExceeded));
    assert_eq!(out_of_fuel.metrics.execution_time, Duration::ZERO);
}

#[test]
fn enforces_the_memory_cap_per_linear_memory() {
    const WASM_PAGE: usize = 64 * 1024;
    let runtime = Runtime::new().unwrap();
    let config = ExecutionConfig::default().memory_limit(Some(WASM_PAGE));

    let initial_allocation = runtime
        .execute(
            &guest_component(&runtime, "i32.const 0"),
            ExecutionConfig::default().memory_limit(Some(WASM_PAGE - 1)),
        )
        .unwrap();
    assert!(matches!(
        initial_allocation.status,
        ExecutionStatus::MemoryExceeded
    ));
    assert_eq!(initial_allocation.metrics.execution_time, Duration::ZERO);

    let allowed_growth = runtime
        .execute(
            &guest_component(&runtime, "i32.const 1 memory.grow 0 i32.const 1 i32.ne"),
            ExecutionConfig::default().memory_limit(Some(2 * WASM_PAGE)),
        )
        .unwrap();
    assert!(matches!(allowed_growth.status, ExecutionStatus::Success));

    let run = |body| {
        runtime
            .execute(&guest_component(&runtime, body), config.clone())
            .unwrap()
            .status
    };
    assert!(matches!(run("i32.const 0"), ExecutionStatus::Success));
    assert!(matches!(
        run("i32.const 1 memory.grow 0 drop i32.const 0"),
        ExecutionStatus::MemoryExceeded
    ));
    assert!(matches!(
        run("i32.const 1 memory.grow 1 i32.const -1 i32.ne"),
        ExecutionStatus::Success
    ));
    assert!(matches!(
        run("i32.const 65536 i32.load drop i32.const 0"),
        ExecutionStatus::Trapped(_)
    ));
}

#[test]
fn distinguishes_command_returns_explicit_exits_and_traps() {
    let runtime = Runtime::new().unwrap();

    assert!(matches!(
        run_guest(&runtime, "i32.const 0"),
        ExecutionStatus::Success
    ));
    assert!(matches!(
        run_guest(&runtime, "i32.const 1"),
        ExecutionStatus::Failed
    ));
    assert!(matches!(
        run_guest(&runtime, "i32.const 0 call $exit-with-code unreachable"),
        ExecutionStatus::Exited(0)
    ));
    assert!(matches!(
        run_guest(&runtime, "i32.const 42 call $exit-with-code unreachable"),
        ExecutionStatus::Exited(42)
    ));
    assert!(matches!(
        run_guest(&runtime, "unreachable"),
        ExecutionStatus::Trapped(_)
    ));
}

#[test]
fn compiled_components_are_reusable_and_bound_to_their_runtime() {
    let runtime = Runtime::new().unwrap();
    let component = guest_component(&runtime, "i32.const 0");
    for _ in 0..2 {
        let result = runtime
            .execute(&component, ExecutionConfig::default())
            .unwrap();
        assert!(result.status.is_success());
    }

    let other_runtime = Runtime::new().unwrap();
    let error = other_runtime
        .execute(&component, ExecutionConfig::default())
        .unwrap_err();
    assert_eq!(error.stage(), RuntimeErrorStage::Instantiate);
    assert!(error.to_string().contains("different runtime"));

    let error = runtime.compile_bytes(b"invalid component").unwrap_err();
    assert_eq!(error.stage(), RuntimeErrorStage::Compile);
}
