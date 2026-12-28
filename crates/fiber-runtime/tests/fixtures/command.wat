(component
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
            unreachable ;; RUN_BODY
        )
    )
    (core instance $guest (instantiate $guest
        (with "" (instance (export "exit-with-code" (func $exit-with-code))))
    ))
    (func $run (result (result))
        (canon lift (core func $guest "run")))
    (instance $command (export "run" (func $run)))
    (export "wasi:cli/run@0.2.12" (instance $command))
)
