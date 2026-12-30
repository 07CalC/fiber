use std::{error::Error, fmt};

/// The phase in which the runtime could not complete an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeErrorStage {
    /// Creating the engine, linker, or epoch worker.
    Initialize,
    /// Loading, compiling, linking, or validating an artifact.
    Compile,
    /// Preparing the store, guest environment, or invocation resources.
    Configure,
    /// Instantiating the component, including its initialization code.
    Instantiate,
    /// Calling the handler, enforcing its deadline, or collecting its response.
    Execute,
}

/// An execution failure annotated with its phase and underlying cause.
///
/// Command and non-HTTP workflow guest outcomes are normally reported as
/// [`crate::ExecutionStatus`]. HTTP workflows return a response or this error.
#[derive(Debug)]
pub struct RuntimeError {
    stage: RuntimeErrorStage,
    source: Box<dyn Error + Send + Sync>,
}

impl RuntimeError {
    pub(crate) fn new(
        stage: RuntimeErrorStage,
        source: impl Into<Box<dyn Error + Send + Sync>>,
    ) -> Self {
        Self {
            stage,
            source: source.into(),
        }
    }

    pub(crate) fn from_backend(stage: RuntimeErrorStage, error: wasmtime::Error) -> Self {
        Self::new(stage, error.into_boxed_dyn_error())
    }

    /// The stage in which the operation failed.
    pub fn stage(&self) -> RuntimeErrorStage {
        self.stage
    }

    /// Whether the invocation exceeded its configured asynchronous deadline.
    pub fn timed_out(&self) -> bool {
        self.source.is::<tokio::time::error::Elapsed>()
    }
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let action = match self.stage {
            RuntimeErrorStage::Initialize => "initialize runtime",
            RuntimeErrorStage::Compile => "compile component",
            RuntimeErrorStage::Configure => "configure execution",
            RuntimeErrorStage::Instantiate => "instantiate component",
            RuntimeErrorStage::Execute => "execute component",
        };
        write!(f, "Failed to {action}: {}", self.source)
    }
}

impl Error for RuntimeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.as_ref())
    }
}
