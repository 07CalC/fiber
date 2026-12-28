use std::{error::Error, fmt};

/// The phase in which the runtime could not complete an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeErrorStage {
    Initialize,
    Compile,
    Configure,
    Instantiate,
    Execute,
}

/// A host or setup error. Guest outcomes are reported in [`crate::ExecutionResult`].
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

    pub fn stage(&self) -> RuntimeErrorStage {
        self.stage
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
