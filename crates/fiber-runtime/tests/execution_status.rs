use std::time::Duration;

use fiber_runtime::{ExecutionStatus, config::ExecutionConfig, runtime::Runtime};
use wasmtime::component::Component;

fn guest_component(runtime: &Runtime, body: &str) -> Component {
    Component::new(
        &runtime.engine,
        format!(
            r#"(component
                (import "wasi:cli/exit@0.2.12" (instance $exit
                    (export "exit-with-code" (func (param "status-code" u8)))
                ))
                (core func $exit-with-code
                    (canon lower (func $exit "exit-with-code")))
                (core module $guest
                    (import "" "exit-with-code" (func $exit-with-code (param i32)))
                    (memory 1)
                    (memory 1 1)
                    (func $start nop)
                    (start $start)
                    (func (export "run") (result i32)
                        {body}
                    )
                )
                (core instance $guest (instantiate $guest
                    (with "" (instance (export "exit-with-code" (func $exit-with-code))))
                ))
                (func $run (result (result))
                    (canon lift (core func $guest "run")))
                (instance $command (export "run" (func $run)))
                (export "wasi:cli/run@0.2.12" (instance $command))
            )"#,
        ),
    )
    .unwrap()
}

fn run_guest(runtime: &Runtime, body: &str) -> ExecutionStatus {
    runtime
        .execute(guest_component(runtime, body), ExecutionConfig::default())
        .unwrap()
        .status
}

#[test]
fn reports_timeout_and_fuel_exhaustion_during_instantiation() {
    let runtime = Runtime::new().unwrap();

    let timed_out = runtime
        .execute(
            guest_component(&runtime, "i32.const 0"),
            ExecutionConfig::default().timeout(0),
        )
        .unwrap();
    assert!(matches!(timed_out.status, ExecutionStatus::Timedout));
    assert_eq!(timed_out.metrics.execution_time, Duration::ZERO);
    assert!(timed_out.metrics.total_time >= timed_out.metrics.instantiation_time);

    let out_of_fuel = runtime
        .execute(
            guest_component(&runtime, "i32.const 0"),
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
            guest_component(&runtime, "i32.const 0"),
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
            guest_component(&runtime, "i32.const 1 memory.grow 0 i32.const 1 i32.ne"),
            ExecutionConfig::default().memory_limit(Some(2 * WASM_PAGE)),
        )
        .unwrap();
    assert!(matches!(allowed_growth.status, ExecutionStatus::Success));

    let run = |body| {
        runtime
            .execute(guest_component(&runtime, body), config.clone())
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
